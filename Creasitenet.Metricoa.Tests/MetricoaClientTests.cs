using System.Diagnostics;
using System.Net;
using System.Text.Json;
using Metricoa;
using Xunit;

namespace Metricoa.Tests;

public sealed class MetricoaClientTests
{
    private sealed record CapturedRequest(string Authorization, string Path, string UserAgent, string Body);

    private sealed class RecordingHandler : HttpMessageHandler
    {
        public List<CapturedRequest> Requests { get; } = [];

        public Func<HttpRequestMessage, string, Task<HttpResponseMessage>>? Responder { get; set; }

        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            var body = request.Content is null
                ? string.Empty
                : await request.Content.ReadAsStringAsync(cancellationToken);

            lock (Requests)
            {
                Requests.Add(new CapturedRequest(
                    request.Headers.Authorization?.ToString() ?? string.Empty,
                    request.RequestUri?.AbsolutePath ?? string.Empty,
                    request.Headers.UserAgent.ToString(),
                    body
                ));
            }

            var response = Responder is null
                ? new HttpResponseMessage(HttpStatusCode.Accepted)
                : await Responder(request, body);

            return response;
        }
    }

    private static (MetricoaClient Client, RecordingHandler Handler, HttpClient Http) CreateClient(
        Action<MetricoaOptions>? configure = null)
    {
        var handler = new RecordingHandler();
        var http = new HttpClient(handler);
        var options = new MetricoaOptions
        {
            IngestUrl = "https://ingest.example.test/",
            Key = "pk_test",
            HttpClient = http,
            FlushInterval = TimeSpan.FromHours(1),
        };
        configure?.Invoke(options);

        return (new MetricoaClient(options), handler, http);
    }

    private static async Task<JsonDocument> WaitForBodyAsync(
        TaskCompletionSource<JsonDocument> received,
        int timeoutMs = 5000)
    {
        return await received.Task.WaitAsync(TimeSpan.FromMilliseconds(timeoutMs));
    }

    private static async Task WaitUntilAsync(Func<bool> condition, int timeoutMs = 5000)
    {
        var stopwatch = Stopwatch.StartNew();

        while (!condition())
        {
            if (stopwatch.ElapsedMilliseconds > timeoutMs)
            {
                throw new TimeoutException("condition was not met in time");
            }

            await Task.Delay(10);
        }
    }

    [Fact]
    public async Task TrackAndFlushSendsBatch()
    {
        var (client, handler, http) = CreateClient();
        using var httpScope = http;
        await using var clientScope = client;

        await client.TrackAsync(
            "order.paid",
            new Dictionary<string, object?> { ["amount"] = 99, ["currency"] = "EUR" },
            userId: "u_123",
            channel: "orders",
            eventId: "5b0c3a0e-2f61-4a9d-9f4c-2b4e8d1a6c11"
        );

        await client.FlushAsync();

        var request = Assert.Single(handler.Requests);
        Assert.Equal("Bearer pk_test", request.Authorization);
        Assert.Equal("/v1/batch", request.Path);
        Assert.Equal("metricoa-dotnet/0.1.1", request.UserAgent);
        Assert.Equal(0, client.Pending);

        using var document = JsonDocument.Parse(request.Body);
        var events = document.RootElement.GetProperty("events");
        Assert.Equal(1, events.GetArrayLength());

        var payload = events[0];
        Assert.Equal("order.paid", payload.GetProperty("event").GetString());
        Assert.Equal("u_123", payload.GetProperty("user_id").GetString());
        Assert.Equal("orders", payload.GetProperty("channel").GetString());
        Assert.Equal(99, payload.GetProperty("properties").GetProperty("amount").GetInt32());
        Assert.Equal("EUR", payload.GetProperty("properties").GetProperty("currency").GetString());
        Assert.Equal("5b0c3a0e-2f61-4a9d-9f4c-2b4e8d1a6c11", payload.GetProperty("event_id").GetString());
        Assert.Matches(@"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$", payload.GetProperty("timestamp").GetString());

        Assert.False(payload.TryGetProperty("notify", out _));
        Assert.False(payload.TryGetProperty("anonymous_id", out _));
    }

    [Fact]
    public async Task BatchSizeTriggersBackgroundFlush()
    {
        var received = new TaskCompletionSource<JsonDocument>(TaskCreationOptions.RunContinuationsAsynchronously);
        var (client, handler, http) = CreateClient(options =>
        {
            options.BatchSize = 2;
        });
        handler.Responder = (_, body) =>
        {
            received.TrySetResult(JsonDocument.Parse(body));

            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.Accepted));
        };
        using var httpScope = http;
        await using var clientScope = client;

        await client.TrackAsync("signup");
        await client.TrackAsync("order.paid");

        using var document = await WaitForBodyAsync(received);
        var events = document.RootElement.GetProperty("events");
        Assert.Equal(2, events.GetArrayLength());
        Assert.Equal("signup", events[0].GetProperty("event").GetString());
        Assert.Equal("order.paid", events[1].GetProperty("event").GetString());
        await WaitUntilAsync(() => client.Pending == 0);
    }

    [Fact]
    public async Task PeriodicIntervalFlushesInBackground()
    {
        var received = new TaskCompletionSource<JsonDocument>(TaskCreationOptions.RunContinuationsAsynchronously);
        var (client, handler, http) = CreateClient(options =>
        {
            options.FlushInterval = TimeSpan.FromMilliseconds(50);
        });
        handler.Responder = (_, body) =>
        {
            received.TrySetResult(JsonDocument.Parse(body));

            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.Accepted));
        };
        using var httpScope = http;
        await using var clientScope = client;

        await client.TrackAsync("signup");

        using var document = await WaitForBodyAsync(received);
        Assert.Equal("signup", document.RootElement.GetProperty("events")[0].GetProperty("event").GetString());
        await WaitUntilAsync(() => client.Pending == 0);
    }

    [Fact]
    public async Task FlushRestoresTheBufferOnFailure()
    {
        var failing = true;
        var (client, handler, http) = CreateClient();
        handler.Responder = (_, _) => Task.FromResult(
            new HttpResponseMessage(failing ? HttpStatusCode.ServiceUnavailable : HttpStatusCode.Accepted)
        );
        using var httpScope = http;
        await using var clientScope = client;

        await client.TrackAsync("signup");

        await Assert.ThrowsAsync<HttpRequestException>(() => client.FlushAsync());
        Assert.Equal(1, client.Pending);

        failing = false;
        await client.FlushAsync();

        Assert.Equal(0, client.Pending);
        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task BufferOverflowDropsOldestEvents()
    {
        var (client, handler, http) = CreateClient(options =>
        {
            options.BatchSize = 100;
            options.MaxBuffer = 100;
        });
        using var httpScope = http;
        await using var clientScope = client;

        for (var index = 0; index <= 100; index++)
        {
            await client.TrackAsync($"event_{index}");
        }

        Assert.Equal(100, client.Pending);
        await client.FlushAsync();

        using var document = JsonDocument.Parse(Assert.Single(handler.Requests).Body);
        var events = document.RootElement.GetProperty("events");
        Assert.Equal(100, events.GetArrayLength());
        Assert.Equal("event_1", events[0].GetProperty("event").GetString());
        Assert.Equal("event_100", events[99].GetProperty("event").GetString());
    }

    [Fact]
    public async Task OptionalFieldsAreSerializedAndNullsAreOmitted()
    {
        var (client, handler, http) = CreateClient();
        using var httpScope = http;
        await using var clientScope = client;

        var timestamp = new DateTimeOffset(2026, 12, 23, 10, 30, 0, TimeSpan.FromHours(1));
        await client.TrackAsync(
            "order.paid",
            anonymousId: "anon_1",
            sessionId: "sess_1",
            level: "success",
            message: "Order paid",
            tags: new Dictionary<string, string> { ["plan"] = "pro" },
            timestamp: timestamp,
            notify: true
        );
        await client.TrackAsync("signup");

        await client.FlushAsync();

        using var document = JsonDocument.Parse(Assert.Single(handler.Requests).Body);
        var events = document.RootElement.GetProperty("events");
        var full = events[0];
        Assert.Equal("anon_1", full.GetProperty("anonymous_id").GetString());
        Assert.Equal("sess_1", full.GetProperty("session_id").GetString());
        Assert.Equal("success", full.GetProperty("level").GetString());
        Assert.Equal("Order paid", full.GetProperty("message").GetString());
        Assert.Equal("pro", full.GetProperty("tags").GetProperty("plan").GetString());
        Assert.Equal("2026-12-23T09:30:00.000Z", full.GetProperty("timestamp").GetString());
        Assert.True(full.GetProperty("notify").GetBoolean());

        var minimal = events[1];
        Assert.Equal("signup", minimal.GetProperty("event").GetString());
        Assert.Empty(minimal.GetProperty("properties").EnumerateObject());
        Assert.False(minimal.TryGetProperty("anonymous_id", out _));
        Assert.False(minimal.TryGetProperty("user_id", out _));
        Assert.False(minimal.TryGetProperty("notify", out _));
    }

    [Fact]
    public async Task DisabledClientIsANoOp()
    {
        var (client, handler, http) = CreateClient(options =>
        {
            options.IngestUrl = "";
            options.Key = "";
        });
        using var httpScope = http;
        await using var clientScope = client;

        Assert.False(client.Enabled);
        await client.TrackAsync("");
        await client.FlushAsync();

        Assert.Equal(0, client.Pending);
        Assert.Empty(handler.Requests);
    }

    [Fact]
    public async Task ValidatesUrlAndIgnoresInvalidOrClosedTracking()
    {
        Assert.Throws<ArgumentException>(() => new MetricoaClient(new MetricoaOptions
        {
            IngestUrl = "not-a-url",
            Key = "pk_test",
        }));

        var errors = new List<Exception>();
        var (client, handler, http) = CreateClient(options => options.OnError = errors.Add);
        using var httpScope = http;

        client.Track(" ");
        client.Track(new string('a', 129));

        Assert.Equal(2, errors.Count);
        Assert.All(errors, exception => Assert.IsType<ArgumentException>(exception));
        Assert.Equal(0, client.Pending);

        await client.DisposeAsync();
        client.Track("signup");

        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.FlushAsync());
        Assert.Empty(handler.Requests);
    }

    [Fact]
    public async Task DefaultServiceEnvironmentChannelAndTagsAreApplied()
    {
        var (client, handler, http) = CreateClient(options =>
        {
            options.Service = "cronago";
            options.Environment = "production";
            options.DefaultChannel = "product";
            options.DefaultTags = new Dictionary<string, string> { ["app"] = "cronago" };
        });
        using var httpScope = http;
        await using var clientScope = client;

        client.Track("user_registered", userId: "u_1");
        client.Track(
            "job_created",
            userId: "u_1",
            channel: "jobs",
            tags: new Dictionary<string, string> { ["app"] = "override" });

        await client.FlushAsync();

        using var document = JsonDocument.Parse(Assert.Single(handler.Requests).Body);
        var events = document.RootElement.GetProperty("events");

        var first = events[0];
        Assert.Equal("product", first.GetProperty("channel").GetString());
        Assert.Equal("cronago", first.GetProperty("tags").GetProperty("service").GetString());
        Assert.Equal("production", first.GetProperty("tags").GetProperty("environment").GetString());
        Assert.Equal("cronago", first.GetProperty("tags").GetProperty("app").GetString());

        var second = events[1];
        Assert.Equal("jobs", second.GetProperty("channel").GetString());
        Assert.Equal("override", second.GetProperty("tags").GetProperty("app").GetString());
    }

    [Fact]
    public async Task DisposeFlushesPendingEvents()
    {
        var (client, handler, http) = CreateClient();
        using var httpScope = http;

        await client.TrackAsync("signup");
        await client.TrackAsync("order.paid");
        await client.DisposeAsync();

        using var document = JsonDocument.Parse(Assert.Single(handler.Requests).Body);
        Assert.Equal(2, document.RootElement.GetProperty("events").GetArrayLength());
    }

    [Fact]
    public async Task ChunksLargeBuffersAccordingToBatchSize()
    {
        var (client, handler, http) = CreateClient(options =>
        {
            options.BatchSize = 2;
            options.MaxBuffer = 10;
        });
        handler.Responder = async (_, _) =>
        {
            await Task.Delay(5);

            return new HttpResponseMessage(HttpStatusCode.Accepted);
        };
        using var httpScope = http;
        await using var clientScope = client;

        for (var index = 0; index < 5; index++)
        {
            await client.TrackAsync($"event_{index}");
        }

        await client.FlushAsync();
        await WaitUntilAsync(() => client.Pending == 0);

        var total = 0;
        foreach (var request in handler.Requests)
        {
            using var document = JsonDocument.Parse(request.Body);
            var count = document.RootElement.GetProperty("events").GetArrayLength();
            Assert.InRange(count, 1, 2);
            total += count;
        }

        Assert.Equal(5, total);
    }
}
