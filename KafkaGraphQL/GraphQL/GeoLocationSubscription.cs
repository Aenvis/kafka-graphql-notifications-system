using GraphQL.Resolvers;
using GraphQL.Types;
using KafkaGraphQL.Models;
using KafkaGraphQL.Services;

namespace KafkaGraphQL.GraphQL;

/// <summary>
/// GraphQL subscription type for real-time GeoLocation updates.
/// </summary>
public class GeoLocationSubscription : ObjectGraphType
{
    public GeoLocationSubscription(Middleware middleware)
    {
        Name = "Subscription";
        Description = "Real-time subscriptions for GeoLocation updates.";

        AddField(new FieldType
        {
            Name = "geoLocationUpdates",
            Description = "Subscribe to real-time geo location updates from Kafka.",
            Type = typeof(GeoLocationType),
            Resolver = new FuncFieldResolver<GeoLocation>(context => context.Source as GeoLocation),
            StreamResolver = new SourceStreamResolver<GeoLocation>(_ => middleware.GeoLocationStream)
        });
    }
}
