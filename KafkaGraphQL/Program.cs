using GraphQL;
using KafkaFlow;
using KafkaFlow.Serializer;
using KafkaGraphQL.GraphQL;
using KafkaGraphQL.Models;
using KafkaGraphQL.Services;

var builder = WebApplication.CreateBuilder(args);

// Register Middleware as singleton (shared Subject for all subscribers)
builder.Services.AddSingleton<Middleware>();

// Configure KafkaFlow
var kafkaBootstrapServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9094";
var kafkaTopic = builder.Configuration["Kafka:Topic"] ?? "geo-locations";
var kafkaGroupId = builder.Configuration["Kafka:GroupId"] ?? "geo-location-consumer-group";

builder.Services.AddKafka(kafka => kafka
    .AddCluster(cluster => cluster
        .WithBrokers(new[] { kafkaBootstrapServers })
        .CreateTopicIfNotExists(kafkaTopic, 1, 1)
        .AddConsumer(consumer => consumer
            .Topic(kafkaTopic)
            .WithGroupId(kafkaGroupId)
            .WithBufferSize(100)
            .WithWorkersCount(1)
            .WithAutoOffsetReset(AutoOffsetReset.Latest)
            .AddMiddlewares(middlewares => middlewares
                .AddSingleTypeDeserializer<GeoLocation, JsonCoreDeserializer>()
                .AddTypedHandlers(handlers => handlers
                    .AddHandler<GeoLocationMessageHandler>()
                )
            )
        )
    )
);

// Register GraphQL types
builder.Services.AddSingleton<GeoLocationType>();
builder.Services.AddSingleton<GeoLocationQuery>();
builder.Services.AddSingleton<GeoLocationSubscription>();
builder.Services.AddSingleton<GeoLocationSchema>();

// Configure GraphQL
builder.Services.AddGraphQL(options => options
    .AddSchema<GeoLocationSchema>()
    .AddSystemTextJson()
    .AddGraphTypes(typeof(GeoLocationSchema).Assembly)
    .AddErrorInfoProvider(opt => opt.ExposeExceptionDetails = builder.Environment.IsDevelopment()));

// Add CORS for development
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
    {
        policy.AllowAnyOrigin()
              .AllowAnyMethod()
              .AllowAnyHeader();
    });
});

var app = builder.Build();

app.UseCors();

// Enable WebSockets for GraphQL subscriptions
app.UseWebSockets();

// GraphQL endpoint with GraphiQL UI
app.UseGraphQL<GeoLocationSchema>("/graphql");
app.UseGraphQLGraphiQL("/ui/graphiql",
    new GraphQL.Server.Ui.GraphiQL.GraphiQLOptions
    {
        GraphQLEndPoint = "/graphql",
        SubscriptionsEndPoint = "/graphql"
    });

// Simple health check endpoint
app.MapGet("/", () => Results.Redirect("/ui/graphiql"));
app.MapGet("/health", () => new { status = "healthy", timestamp = DateTime.UtcNow });

// Test endpoint to manually trigger a message (bypasses Kafka)
app.MapGet("/test", (Middleware middleware) =>
{
    var testLocation = new GeoLocation
    {
        Id = Guid.NewGuid().ToString(),
        Latitude = 52.2297,
        Longitude = 21.0122,
        Label = "Test Warsaw",
        Timestamp = DateTime.UtcNow
    };
    middleware.Publish(testLocation);
    return Results.Ok(new { message = "Test location published", location = testLocation });
});

// Start KafkaFlow bus
var kafkaBus = app.Services.CreateKafkaBus();
await kafkaBus.StartAsync();

app.Logger.LogInformation("Starting Kafka GraphQL PoC with KafkaFlow...");
app.Logger.LogInformation("GraphiQL UI: http://localhost:5000/ui/graphiql");
app.Logger.LogInformation("GraphQL Endpoint: http://localhost:5000/graphql");

await app.RunAsync();

// Stop KafkaFlow bus on shutdown
await kafkaBus.StopAsync();
