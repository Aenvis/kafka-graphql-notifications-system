using GraphQL.Types;

namespace KafkaGraphQL.GraphQL;

/// <summary>
/// Root query type for GraphQL schema.
/// Provides a simple health check endpoint.
/// </summary>
public class GeoLocationQuery : ObjectGraphType
{
    public GeoLocationQuery()
    {
        Name = "Query";
        Description = "Root query type for the GeoLocation API.";

        Field<StringGraphType>("health")
            .Description("Health check endpoint.")
            .Resolve(_ => "GraphQL server is running!");

        Field<StringGraphType>("version")
            .Description("API version.")
            .Resolve(_ => "1.0.0");
    }
}
