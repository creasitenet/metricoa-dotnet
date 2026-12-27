namespace Metricoa;

/// <summary>
/// Configuration for <see cref="MetricoaClient"/>.
///
/// <see cref="IngestUrl"/> and <see cref="Key"/> are required for delivery.
/// When either is empty or <see cref="Enabled"/> is false, the client is a
/// no-op, which keeps local and test environments safe by default.
/// </summary>
public sealed class MetricoaOptions
{
    /// <summary>Enables event delivery. False makes the client a no-op even with a URL and key.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>Base URL of the Metricoa host, for example https://metricoa.com.</summary>
    public string? IngestUrl { get; set; }

    /// <summary>Project ingestion key (pk_live_...).</summary>
    public string? Key { get; set; }

    /// <summary>Optional service tag added to every event (for example "cronago").</summary>
    public string? Service { get; set; }

    /// <summary>Optional environment tag added to every event (for example "production").</summary>
    public string? Environment { get; set; }

    /// <summary>Optional channel used when an event does not provide its own.</summary>
    public string? DefaultChannel { get; set; }

    /// <summary>Optional tags applied to every event. Event-level tags override them.</summary>
    public IReadOnlyDictionary<string, string>? DefaultTags { get; set; }

    /// <summary>Number of buffered events that triggers a background flush. Default: 100.</summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>Timeout for one batch HTTP request. Default: 2 seconds.</summary>
    public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>Maximum number of events kept in memory. Oldest events are dropped first. Default: 1000.</summary>
    public int MaxBuffer { get; set; } = 1000;

    /// <summary>Background flush cadence. Default: 5 seconds.</summary>
    public TimeSpan FlushInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Optional HTTP client (useful for tests or custom handlers).</summary>
    public HttpClient? HttpClient { get; set; }

    /// <summary>Optional callback invoked when a background flush or validation fails.</summary>
    public Action<Exception>? OnError { get; set; }
}
