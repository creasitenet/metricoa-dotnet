# Metricoa — C# / .NET SDK

Small .NET client for **Metricoa**: buffer product events, flush them in
batches to `POST /v1/batch`, and never let a slow collector break the host
application.

[GitHub](https://github.com/creasitenet/metricoa-dotnet) ·
[Issues](https://github.com/creasitenet/metricoa-dotnet/issues)

> The package id is `Creasitenet.Metricoa`; NuGet publication for `v0.1.1` is
> pending.

## Requirements

- .NET 10
- `Microsoft.Extensions.Configuration.Abstractions`,
  `Microsoft.Extensions.DependencyInjection.Abstractions` and
  `Microsoft.Extensions.Logging.Abstractions` (standard ASP.NET Core / .NET
  hosting abstractions, already present in most applications)

## Installation

```bash
dotnet add package Creasitenet.Metricoa --version 0.1.1
```

## Usage in ASP.NET Core or the .NET Generic Host

```csharp
using Metricoa;

builder.Services.AddMetricoa(builder.Configuration);

// In an endpoint, controller or service:
public sealed class CheckoutService(IMetricoaClient metricoa)
{
    public void Paid(string userId)
    {
        metricoa.Track(
            "order.paid",
            new Dictionary<string, object?> { ["amount"] = 99, ["currency"] = "EUR" },
            userId: userId,
            channel: "orders");
    }
}
```

`AddMetricoa` reads the `Metricoa` configuration section, then `METRICOA_*`
environment variables:

| Configuration key | Environment variable | Default |
|---|---|---|
| `Metricoa:Enabled` | `METRICOA_ENABLED` | `true` |
| `Metricoa:Url` | `METRICOA_URL` | `https://metricoa.com` |
| `Metricoa:Key` | `METRICOA_KEY` | empty → no-op |
| `Metricoa:Service` | `METRICOA_SERVICE` | empty |
| `Metricoa:Environment` | `METRICOA_ENVIRONMENT` | empty |
| `Metricoa:DefaultChannel` | `METRICOA_DEFAULT_CHANNEL` | empty |
| `Metricoa:BatchSize` | `METRICOA_BATCH_SIZE` | `100` |
| `Metricoa:TimeoutSeconds` | `METRICOA_TIMEOUT_SECONDS` | `2` |
| `Metricoa:MaxBuffer` | `METRICOA_MAX_BUFFER` | `1000` |
| `Metricoa:FlushIntervalSeconds` | `METRICOA_FLUSH_INTERVAL_SECONDS` | `5` |

`Service` and `Environment` are added as tags on every event. The client is
registered as a singleton (`IMetricoaClient` and `MetricoaClient`), starts its
background loop with the host and flushes pending events when the host is
disposed. Delivery failures are logged through `ILoggerFactory` when
available; an event call never fails a request.

If `Metricoa:Key` is empty or `Metricoa:Enabled=false`, the client is a no-op.
Local and test environments are therefore safe by default.

## Usage without a host

```csharp
using Metricoa;

var options = new MetricoaOptions
{
    IngestUrl = "https://metricoa.com",
    Key = "pk_live_...",
    Service = "cronago",
    Environment = "production",
    BatchSize = 100,                      // default
    Timeout = TimeSpan.FromSeconds(2),    // default
    MaxBuffer = 1000,                     // default
    FlushInterval = TimeSpan.FromSeconds(5), // default
    // HttpClient = customClient,
    // OnError = exception => logger.LogWarning(exception, "metricoa flush failed"),
};

await using var client = new MetricoaClient(options);

client.Track(
    "order.paid",
    new Dictionary<string, object?> { ["amount"] = 99, ["currency"] = "EUR" },
    userId: "u_123",
    channel: "orders");

await client.FlushAsync();
```

## API

```csharp
void Track(string eventName,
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

Task TrackAsync(/* same parameters */);
Task FlushAsync(CancellationToken cancellationToken = default);
ValueTask DisposeAsync();
bool Enabled { get; }
int Pending { get; }
```

`Track` buffers an event without blocking or throwing. Invalid event names and
tracking after disposal are reported through `OnError` and dropped; network
failures belong to the background flusher. `TrackAsync` is a compatibility
wrapper around `Track`.

Events are buffered in memory and flushed:

- when the buffer reaches `BatchSize`;
- every `FlushInterval`;
- on `FlushAsync()`;
- on `DisposeAsync()` (`await using`) or host shutdown.

`event_id` is generated client-side and kept stable only for that payload;
pass `eventId` explicitly when retrying the same event. If the collector is
unavailable, the batch is restored to the bounded buffer (oldest events are
dropped when `MaxBuffer` is reached). Delivery is best-effort; this version
has no persistent queue.

## Event shape

```json
{
  "event": "order.paid",
  "event_id": "uuid",
  "timestamp": "2026-12-11T16:00:00.000Z",
  "user_id": "u_123",
  "channel": "orders",
  "level": "default",
  "message": "Order paid",
  "properties": { "amount": 99 },
  "tags": { "service": "cronago", "environment": "production", "plan": "pro" }
}
```

## Local development

```bash
dotnet test Creasitenet.Metricoa.Tests/Creasitenet.Metricoa.Tests.csproj
dotnet pack Creasitenet.Metricoa/Creasitenet.Metricoa.csproj --configuration Release
```

## License

MIT. See [LICENSE](LICENSE).
