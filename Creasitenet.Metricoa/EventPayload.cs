using System.Text.Json.Serialization;

namespace Metricoa;

/// <summary>Wire payload accepted by POST /v1/batch.</summary>
internal sealed class EventPayload
{
    [JsonPropertyName("event")]
    public string Event { get; set; } = string.Empty;

    [JsonPropertyName("event_id")]
    public string EventId { get; set; } = string.Empty;

    [JsonPropertyName("timestamp")]
    public string Timestamp { get; set; } = string.Empty;

    [JsonPropertyName("user_id")]
    public string? UserId { get; set; }

    [JsonPropertyName("anonymous_id")]
    public string? AnonymousId { get; set; }

    [JsonPropertyName("session_id")]
    public string? SessionId { get; set; }

    [JsonPropertyName("channel")]
    public string? Channel { get; set; }

    [JsonPropertyName("level")]
    public string? Level { get; set; }

    [JsonPropertyName("message")]
    public string? Message { get; set; }

    [JsonPropertyName("tags")]
    public Dictionary<string, string>? Tags { get; set; }

    [JsonPropertyName("properties")]
    public Dictionary<string, object?> Properties { get; set; } = [];

    [JsonPropertyName("notify")]
    public bool? Notify { get; set; }
}

internal sealed class BatchRequest
{
    [JsonPropertyName("events")]
    public List<EventPayload> Events { get; set; } = [];
}
