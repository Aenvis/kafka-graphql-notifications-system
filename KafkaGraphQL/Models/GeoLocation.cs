using System.Text.Json.Serialization;

namespace KafkaGraphQL.Models;

/// <summary>
/// Represents a geographic location with coordinates and metadata.
/// </summary>
public class GeoLocation
{
    /// <summary>
    /// Unique identifier for the location.
    /// </summary>
    [JsonPropertyName("id")]
    public string Id { get; set; } = Guid.NewGuid().ToString();

    /// <summary>
    /// Latitude coordinate (-90 to 90).
    /// </summary>
    [JsonPropertyName("latitude")]
    public double Latitude { get; set; }

    /// <summary>
    /// Longitude coordinate (-180 to 180).
    /// </summary>
    [JsonPropertyName("longitude")]
    public double Longitude { get; set; }

    /// <summary>
    /// Human-readable label for the location.
    /// </summary>
    [JsonPropertyName("label")]
    public string Label { get; set; } = string.Empty;

    /// <summary>
    /// Timestamp when the location was recorded.
    /// </summary>
    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;
}
