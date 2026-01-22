using GraphQL.Types;

namespace KafkaGraphQL.GraphQL;

/// <summary>
/// GraphQL schema that combines query and subscription types.
/// </summary>
public class GeoLocationSchema : Schema
{
    public GeoLocationSchema(IServiceProvider serviceProvider) : base(serviceProvider)
    {
        Query = serviceProvider.GetRequiredService<GeoLocationQuery>();
        Subscription = serviceProvider.GetRequiredService<GeoLocationSubscription>();
    }
}
