# Metricoa — C# / .NET SDK

Small .NET client for **Metricoa**: buffer product events, flush them in
batches to `POST /v1/batch`, and never let a slow collector break the host
application.

[GitHub](https://github.com/creasitenet/metricoa-dotnet) ·
[Issues](https://github.com/creasitenet/metricoa-dotnet/issues)

> The package id is `Creasitenet.Metricoa`; NuGet publication for `v0.1.0` is
> pending.

## Requirements

- .NET 10
- No external dependencies

## Installation

```bash
dotnet add package Creasitenet.Metricoa --version 0.1.0
```

## Usage

```csharp
using Metricoa;

var options = new MetricoaOptions
{
    IngestUrl = Environment.GetEnvironmentVariable("METRICOA_URL"),
    Key = Environment.GetEnvironmentVariable("METRICOA_KEY"),
};

await using var client = new MetricoaClient(options);

await client.TrackAsync(
    "order.paid",
    new Dictionary<string, object?> { ["amount"] = 99, ["currency"] = "EUR" },
    userId: "u_123",
    channel: "orders");

await client.FlushAsync();
```

If `IngestUrl` or `Key` is empty, the client is a no-op. Local and test
environments are therefore safe by default.

## Configuration

```csharp
var options = new MetricoaOptions
{
    IngestUrl = "https://metricoa.com",
    Key = "pk_live_...",
    BatchSize = 100,                      // default
    Timeout = TimeSpan.FromSeconds(2),    // default
    MaxBuffer = 1000,                     // default
    FlushInterval = TimeSpan.FromSeconds(5), // default
    // HttpClient = customClient,
    // OnError = exception => logger.LogWarning(exception, "metricoa flush failed"),
};
```

| Property | Default | Role |
|---|---|---|
| `BatchSize` | `100` | Flush trigger and HTTP batch size |
| `Timeout` | `2s` | Per-batch HTTP timeout |
| `MaxBuffer` | `1000` | Bounded retry buffer |
| `FlushInterval` | `5s` | Background flush cadence |

## API

```csharp
Task TrackAsync(string eventName,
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

Task FlushAsync(CancellationToken cancellationToken = default);
ValueTask DisposeAsync();
bool Enabled { get; }
int Pending { get; }
```

Events are buffered in memory and flushed:

- when the buffer reaches `BatchSize`;
- every `FlushInterval`;
- on `FlushAsync()`;
- on `DisposeAsync()` (`await using`).

`event_id` is generated client-side and kept stable only for that payload;
pass `eventId` explicitly when retrying the same event. `TrackAsync` never
performs a synchronous HTTP request. If the collector is unavailable, the
batch is restored to the bounded buffer (oldest events are dropped when
`MaxBuffer` is reached). Delivery is best-effort; this version has no
persistent queue.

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
  "tags": { "plan": "pro" }
}
```

## Local development

```bash
dotnet test Creasitenet.Metricoa.Tests/Creasitenet.Metricoa.Tests.csproj
dotnet pack Creasitenet.Metricoa/Creasitenet.Metricoa.csproj --configuration Release
```

## License

MIT. See [LICENSE](LICENSE).
