namespace Metricoa;

/// <summary>
/// Interface implemented by <see cref="MetricoaClient"/>. Inject this interface
/// in application code and tests instead of the concrete client.
/// </summary>
public interface IMetricoaClient : IAsyncDisposable
{
    /// <summary>Reports whether the client has an ingest URL and key.</summary>
    bool Enabled { get; }

    /// <summary>Number of events currently buffered in memory.</summary>
    int Pending { get; }

    /// <summary>
    /// Buffers one event without blocking or throwing. Invalid names and
    /// tracking after disposal are reported through <see cref="MetricoaOptions.OnError"/>
    /// and dropped.
    /// </summary>
    void Track(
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
        bool? notify = null);

    /// <summary>Async-compatible wrapper around <see cref="Track"/>.</summary>
    Task TrackAsync(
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
        CancellationToken cancellationToken = default);

    /// <summary>Sends all currently buffered events.</summary>
    Task FlushAsync(CancellationToken cancellationToken = default);
}
