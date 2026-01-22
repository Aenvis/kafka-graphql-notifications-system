using System.Reactive.Subjects;
using KafkaGraphQL.Models;

namespace KafkaGraphQL.Services;

/// <summary>
/// Middleware service that bridges Kafka messages to GraphQL subscriptions using Rx Subject.
/// Acts as a central message hub for geo location data.
/// </summary>
public class Middleware : IDisposable
{
    private readonly Subject<GeoLocation> _geoLocationSubject = new();
    private readonly ILogger<Middleware> _logger;
    private bool _disposed;

    public Middleware(ILogger<Middleware> logger)
    {
        _logger = logger;
    }

    /// <summary>
    /// Observable stream of GeoLocation updates for GraphQL subscriptions.
    /// </summary>
    public IObservable<GeoLocation> GeoLocationStream => _geoLocationSubject;

    /// <summary>
    /// Publishes a new GeoLocation to all subscribers.
    /// Called by the Kafka consumer when a message is received.
    /// </summary>
    /// <param name="location">The geo location to publish.</param>
    public void Publish(GeoLocation location)
    {
        if (_disposed)
        {
            _logger.LogWarning("Attempted to publish to disposed Middleware");
            return;
        }

        _logger.LogInformation(
            "Publishing GeoLocation: Id={Id}, Label={Label}, Lat={Latitude}, Lon={Longitude}",
            location.Id, location.Label, location.Latitude, location.Longitude);

        _geoLocationSubject.OnNext(location);
    }

    /// <summary>
    /// Signals completion of the stream (typically on application shutdown).
    /// </summary>
    public void Complete()
    {
        if (!_disposed)
        {
            _logger.LogInformation("Completing GeoLocation stream");
            _geoLocationSubject.OnCompleted();
        }
    }

    /// <summary>
    /// Signals an error on the stream.
    /// </summary>
    /// <param name="error">The error that occurred.</param>
    public void Error(Exception error)
    {
        if (!_disposed)
        {
            _logger.LogError(error, "Error in GeoLocation stream");
            _geoLocationSubject.OnError(error);
        }
    }

    public void Dispose()
    {
        if (_disposed) return;
        
        _disposed = true;
        _geoLocationSubject.Dispose();
        _logger.LogInformation("Middleware disposed");
    }
}
