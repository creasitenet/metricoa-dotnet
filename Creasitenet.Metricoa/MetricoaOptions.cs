namespace Metricoa;

/// <summary>
/// Configuration for <see cref="MetricoaClient"/>.
///
/// <see cref="IngestUrl"/> and <see cref="Key"/> are required for delivery.
/// When either is empty, the client is a no-op, which keeps local and test
/// environments safe by default.
/// </summary>
public sealed class MetricoaOptions
{
    /// <summary>Base URL of the Metricoa host, for example https://metricoa.com.</summary>
    public string? IngestUrl { get; set; }

    /// <summary>Project ingestion key (pk_live_...).</summary>
    public string? Key { get; set; }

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

    /// <summary>Optional callback invoked when a background flush fails.</summary>
    public Action<Exception>? OnError { get; set; }
}
