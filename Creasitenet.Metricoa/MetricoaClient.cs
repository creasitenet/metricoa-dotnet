using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Metricoa;

/// <summary>
/// Buffers product events and sends them in batches to Metricoa.
///
/// Network failures never throw from <see cref="Track"/>: the batch is
/// retained in a bounded in-memory buffer and retried later. The buffer is
/// process-local; events still pending when the process exits are lost.
/// </summary>
public sealed class MetricoaClient : IMetricoaClient
{
    private const int DefaultBatchSize = 100;
    private const int DefaultMaxBuffer = 1000;
    private const string UserAgent = "metricoa-dotnet/0.1.1";

    private static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan DefaultFlushInterval = TimeSpan.FromSeconds(5);

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    private readonly bool _enabled;
    private readonly bool _ownsHttpClient;
    private readonly string _ingestUrl = string.Empty;
    private readonly string _key = string.Empty;
    private readonly int _batchSize;
    private readonly int _maxBuffer;
    private readonly TimeSpan _timeout;
    private readonly HttpClient _httpClient;
    private readonly Action<Exception>? _onError;
    private readonly string? _service;
    private readonly string? _environment;
    private readonly string? _defaultChannel;
    private readonly Dictionary<string, string>? _defaultTags;

    private readonly object _gate = new();
    private List<EventPayload> _buffer = [];
    private readonly SemaphoreSlim _flushLock = new(1, 1);
    private readonly SemaphoreSlim _wake = new(0, 1);
    private readonly CancellationTokenSource _stopping = new();
    private readonly Task? _background;
    private bool _disposed;

    public MetricoaClient(MetricoaOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var ingestUrl = options.IngestUrl?.Trim() ?? string.Empty;
        var key = options.Key?.Trim() ?? string.Empty;
        _enabled = options.Enabled && ingestUrl.Length > 0 && key.Length > 0;

        if (_enabled)
        {
            if (!Uri.TryCreate(ingestUrl, UriKind.Absolute, out var parsed)
                || (parsed.Scheme != Uri.UriSchemeHttp && parsed.Scheme != Uri.UriSchemeHttps))
            {
                throw new ArgumentException($"metricoa: invalid ingest URL '{ingestUrl}'.", nameof(options));
            }

            _ingestUrl = ingestUrl.TrimEnd('/');
            _key = key;
        }

        _batchSize = options.BatchSize > 0 ? options.BatchSize : DefaultBatchSize;
        _maxBuffer = Math.Max(
            options.MaxBuffer > 0 ? options.MaxBuffer : DefaultMaxBuffer,
            _batchSize
        );
        _timeout = options.Timeout > TimeSpan.Zero ? options.Timeout : DefaultTimeout;
        var flushInterval = options.FlushInterval > TimeSpan.Zero ? options.FlushInterval : DefaultFlushInterval;
        _onError = options.OnError;
        _service = Optional(options.Service);
        _environment = Optional(options.Environment);
        _defaultChannel = Optional(options.DefaultChannel);
        _defaultTags = options.DefaultTags is { Count: > 0 }
            ? new Dictionary<string, string>(options.DefaultTags, StringComparer.Ordinal)
            : null;
        _ownsHttpClient = options.HttpClient is null;
        _httpClient = options.HttpClient ?? new HttpClient { Timeout = Timeout.InfiniteTimeSpan };

        if (_enabled)
        {
            _background = Task.Run(() => BackgroundLoopAsync(flushInterval, _stopping.Token));
        }
    }

    /// <summary>Reports whether the client has an ingest URL and key.</summary>
    public bool Enabled => _enabled;

    /// <summary>Number of events currently buffered in memory.</summary>
    public int Pending
    {
        get
        {
            lock (_gate)
            {
                return _buffer.Count;
            }
        }
    }

    /// <summary>
    /// Buffers one event without blocking or throwing. Invalid names and
    /// tracking after disposal are reported through
    /// <see cref="MetricoaOptions.OnError"/> and dropped; network failures
    /// belong to the background flusher.
    /// </summary>
    public void Track(
        string eventName,
        IReadOnlyDictionary<string, object?>? properties = null,
        string? userId = null,
        string? anonymousId = null,
        string? sessionId = null,
        string? channel = null,
        string? level = null,
        string? message = null,
        IReadOnlyDictionary<string, string>? tags = null,
        DateTimeOffset? timestamp = null,
        string? eventId = null,
        bool? notify = null)
    {
        if (!_enabled)
        {
            return;
        }

        var name = eventName?.Trim() ?? string.Empty;
        if (name.Length == 0)
        {
            Report(new ArgumentException("metricoa: event is required.", nameof(eventName)));
            return;
        }

        if (name.Length > 128)
        {
            Report(new ArgumentException("metricoa: event must be at most 128 characters.", nameof(eventName)));
            return;
        }

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }
        }

        var payload = new EventPayload
        {
            Event = name,
            EventId = Guid.TryParse(eventId, out _) ? eventId! : Guid.NewGuid().ToString(),
            Timestamp = (timestamp ?? DateTimeOffset.UtcNow)
                .ToUniversalTime()
                .ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture),
            UserId = Optional(userId),
            AnonymousId = Optional(anonymousId),
            SessionId = Optional(sessionId),
            Channel = Optional(channel) ?? _defaultChannel,
            Level = Optional(level),
            Message = Optional(message),
            Tags = BuildTags(tags),
            Properties = properties is { Count: > 0 }
                ? new Dictionary<string, object?>(properties)
                : [],
            Notify = notify,
        };

        var shouldFlush = false;

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            if (_buffer.Count >= _maxBuffer)
            {
                _buffer.RemoveRange(0, _buffer.Count - _maxBuffer + 1);
            }

            _buffer.Add(payload);
            shouldFlush = _buffer.Count >= _batchSize;
        }

        if (shouldFlush)
        {
            SignalFlush();
        }
    }

    /// <summary>Async-compatible wrapper around <see cref="Track"/>.</summary>
    public Task TrackAsync(
        string eventName,
        IReadOnlyDictionary<string, object?>? properties = null,
        string? userId = null,
        string? anonymousId = null,
        string? sessionId = null,
        string? channel = null,
        string? level = null,
        string? message = null,
        IReadOnlyDictionary<string, string>? tags = null,
        DateTimeOffset? timestamp = null,
        string? eventId = null,
        bool? notify = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Track(
            eventName,
            properties,
            userId,
            anonymousId,
            sessionId,
            channel,
            level,
            message,
            tags,
            timestamp,
            eventId,
            notify);

        return Task.CompletedTask;
    }

    /// <summary>
    /// Sends all currently buffered events. A failed send restores the unsent
    /// events to the buffer and throws; the background worker will retry later.
    /// </summary>
    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        if (!_enabled)
        {
            return;
        }

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
        }

        await FlushCoreAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Stops the background worker, flushes pending events, and disposes resources.</summary>
    public async ValueTask DisposeAsync()
    {
        Task? background;

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            background = _background;
        }

        _stopping.Cancel();

        if (background is not null)
        {
            try
            {
                await background.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected when the background loop stops.
            }
        }

        if (_enabled)
        {
            try
            {
                await FlushCoreAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                Report(exception);
            }
        }

        _stopping.Dispose();
        _flushLock.Dispose();
        _wake.Dispose();

        if (_ownsHttpClient)
        {
            _httpClient.Dispose();
        }
    }

    private async Task BackgroundLoopAsync(TimeSpan flushInterval, CancellationToken stopping)
    {
        while (!stopping.IsCancellationRequested)
        {
            try
            {
                await _wake.WaitAsync(flushInterval, stopping).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            try
            {
                await FlushCoreAsync(stopping).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stopping.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                Report(exception);
            }
        }
    }

    private void SignalFlush()
    {
        try
        {
            if (_wake.CurrentCount == 0)
            {
                _wake.Release();
            }
        }
        catch (SemaphoreFullException)
        {
            // Another signal is already pending; one wake-up is enough.
        }
    }

    private async Task FlushCoreAsync(CancellationToken cancellationToken)
    {
        await _flushLock.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            List<EventPayload> batch;

            lock (_gate)
            {
                if (_buffer.Count == 0)
                {
                    return;
                }

                batch = _buffer;
                _buffer = [];
            }

            while (batch.Count > 0)
            {
                var size = Math.Min(_batchSize, batch.Count);
                var chunk = batch.GetRange(0, size);
                batch.RemoveRange(0, size);

                try
                {
                    await SendAsync(chunk, cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    Restore(chunk, batch);

                    throw;
                }
            }
        }
        finally
        {
            _flushLock.Release();
        }
    }

    private void Restore(List<EventPayload> failed, List<EventPayload> unsent)
    {
        lock (_gate)
        {
            var restored = new List<EventPayload>(failed.Count + unsent.Count + _buffer.Count);
            restored.AddRange(failed);
            restored.AddRange(unsent);
            restored.AddRange(_buffer);

            if (restored.Count > _maxBuffer)
            {
                restored.RemoveRange(0, restored.Count - _maxBuffer);
            }

            _buffer.Clear();
            _buffer.AddRange(restored);
        }
    }

    private async Task SendAsync(List<EventPayload> events, CancellationToken cancellationToken)
    {
        var body = JsonSerializer.SerializeToUtf8Bytes(
            new BatchRequest { Events = events },
            JsonOptions
        );

        using var request = new HttpRequestMessage(HttpMethod.Post, $"{_ingestUrl}/v1/batch")
        {
            Content = new ByteArrayContent(body),
        };
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _key);
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        request.Headers.TryAddWithoutValidation("User-Agent", UserAgent);
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(_timeout);

        HttpResponseMessage response;

        try
        {
            response = await _httpClient
                .SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException exception) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("metricoa: batch request timed out.", exception);
        }
        catch (HttpRequestException exception)
        {
            throw new HttpRequestException("metricoa: batch request failed.", exception);
        }

        using (response)
        {
            if (!response.IsSuccessStatusCode)
            {
                throw new HttpRequestException(
                    $"metricoa: ingest returned {(int)response.StatusCode} {response.ReasonPhrase}.",
                    null,
                    response.StatusCode == 0 ? null : response.StatusCode
                );
            }
        }
    }

    private Dictionary<string, string>? BuildTags(IReadOnlyDictionary<string, string>? tags)
    {
        if (_defaultTags is null && _service is null && _environment is null && tags is not { Count: > 0 })
        {
            return null;
        }

        var merged = new Dictionary<string, string>(StringComparer.Ordinal);

        if (_defaultTags is not null)
        {
            foreach (var (key, value) in _defaultTags)
            {
                merged[key] = value;
            }
        }

        if (_service is not null) merged["service"] = _service;
        if (_environment is not null) merged["environment"] = _environment;

        if (tags is not null)
        {
            foreach (var (key, value) in tags)
            {
                merged[key] = value;
            }
        }

        return merged.Count == 0 ? null : merged;
    }

    private void Report(Exception exception)
    {
        try
        {
            _onError?.Invoke(exception);
        }
        catch
        {
            // A failing error callback must never break event tracking.
        }
    }

    private static string? Optional(string? value)
        => string.IsNullOrWhiteSpace(value) ? null : value;
}
