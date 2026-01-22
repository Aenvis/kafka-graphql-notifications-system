using KafkaFlow;
using KafkaGraphQL.Models;

namespace KafkaGraphQL.Services;

/// <summary>
/// KafkaFlow message handler for GeoLocation messages.
/// Forwards received messages to the Middleware for GraphQL subscription.
/// </summary>
public class GeoLocationMessageHandler : IMessageHandler<GeoLocation>
{
    private readonly ILogger<GeoLocationMessageHandler> _logger;
    private readonly Middleware _middleware;

    public GeoLocationMessageHandler(
        ILogger<GeoLocationMessageHandler> logger,
        Middleware middleware)
    {
        _logger = logger;
        _middleware = middleware;
    }

    public Task Handle(IMessageContext context, GeoLocation message)
    {
        _logger.LogInformation(
            "Received GeoLocation from Kafka: Id={Id}, Label={Label}, Lat={Latitude}, Lon={Longitude}",
            message.Id, message.Label, message.Latitude, message.Longitude);

        // Ensure timestamp is set if not provided
        if (message.Timestamp == default)
        {
            message.Timestamp = DateTime.UtcNow;
        }

        // Ensure ID is set if not provided
        if (string.IsNullOrEmpty(message.Id))
        {
            message.Id = Guid.NewGuid().ToString();
        }

        // Forward to Middleware for GraphQL subscription
        _middleware.Publish(message);

        return Task.CompletedTask;
    }
}
