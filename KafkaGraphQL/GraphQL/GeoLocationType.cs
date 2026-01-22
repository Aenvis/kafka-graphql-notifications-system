using GraphQL.Types;
using KafkaGraphQL.Models;

namespace KafkaGraphQL.GraphQL;

/// <summary>
/// GraphQL type definition for GeoLocation.
/// </summary>
public class GeoLocationType : ObjectGraphType<GeoLocation>
{
    public GeoLocationType()
    {
        Name = "GeoLocation";
        Description = "A geographic location with coordinates and metadata.";

        Field(x => x.Id)
            .Description("Unique identifier for the location.");

        Field(x => x.Latitude)
            .Description("Latitude coordinate (-90 to 90).");

        Field(x => x.Longitude)
            .Description("Longitude coordinate (-180 to 180).");

        Field(x => x.Label)
            .Description("Human-readable label for the location.");

        Field(x => x.Timestamp)
            .Description("Timestamp when the location was recorded.");
    }
}
