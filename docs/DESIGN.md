# Kafka to GraphQL Real-Time Notification System

## Design Document

This document describes the architecture and implementation of a real-time notification system that bridges Apache Kafka messages to GraphQL subscriptions using .NET Reactive Extensions (Rx).

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Data Flow](#data-flow)
4. [Components](#components)
5. [Technology Stack](#technology-stack)
6. [Implementation Guide](#implementation-guide)
7. [Configuration](#configuration)
8. [Testing](#testing)
9. [Extending the System](#extending-the-system)

---

## Overview

### Problem Statement

Modern applications often need to:
- Consume events from message brokers (Kafka)
- Push real-time updates to web clients
- Maintain loose coupling between message consumers and API layers

### Solution

This system uses **Reactive Extensions (Rx)** as a bridge between Kafka consumers and GraphQL subscriptions, enabling:
- Decoupled architecture
- Real-time push notifications via WebSocket
- Type-safe message handling
- Scalable event-driven design

---

## Architecture

### High-Level Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│                 │     │                 │     │                 │     │                 │
│  Kafka Broker   │────▶│  KafkaFlow      │────▶│   Middleware    │────▶│    GraphQL      │
│                 │     │  Consumer       │     │   (Subject<T>)  │     │  Subscription   │
│                 │     │                 │     │                 │     │                 │
└─────────────────┘     └─────────────────┘     └─────────────────┘     └─────────────────┘
                                │                       │                       │
                                │                       │                       │
                                ▼                       ▼                       ▼
                        ┌───────────────┐       ┌───────────────┐       ┌───────────────┐
                        │ Message       │       │ IObservable   │       │ WebSocket     │
                        │ Handler       │       │ Stream        │       │ Connection    │
                        └───────────────┘       └───────────────┘       └───────────────┘
```

### Component Diagram

```
┌────────────────────────────────────────────────────────────────────────────┐
│                              .NET Application                               │
├────────────────────────────────────────────────────────────────────────────┤
│                                                                            │
│  ┌──────────────────┐    ┌──────────────────┐    ┌──────────────────┐     │
│  │   KafkaFlow      │    │    Middleware    │    │     GraphQL      │     │
│  │   Consumer       │    │    Service       │    │     Schema       │     │
│  │                  │    │                  │    │                  │     │
│  │  ┌────────────┐  │    │  ┌────────────┐  │    │  ┌────────────┐  │     │
│  │  │  Message   │  │───▶│  │ Subject<T> │  │───▶│  │Subscription│  │     │
│  │  │  Handler   │  │    │  │            │  │    │  │  Resolver  │  │     │
│  │  └────────────┘  │    │  └────────────┘  │    │  └────────────┘  │     │
│  └──────────────────┘    └──────────────────┘    └──────────────────┘     │
│                                                                            │
└────────────────────────────────────────────────────────────────────────────┘
```

---

## Data Flow

### Sequence Diagram

```
┌──────┐     ┌───────┐     ┌─────────┐     ┌──────────┐     ┌────────────┐     ┌────────┐
│Kafka │     │KafkaFlow    │ Message │     │Middleware│     │  GraphQL   │     │ Client │
│Broker│     │Consumer│    │ Handler │     │(Subject) │     │Subscription│     │        │
└──┬───┘     └───┬────┘    └────┬────┘     └────┬─────┘     └─────┬──────┘     └───┬────┘
   │             │              │               │                 │                │
   │             │              │               │                 │   Subscribe    │
   │             │              │               │                 │◀───────────────│
   │             │              │               │                 │                │
   │  Message    │              │               │                 │                │
   │────────────▶│              │               │                 │                │
   │             │  Deserialize │               │                 │                │
   │             │─────────────▶│               │                 │                │
   │             │              │    Publish    │                 │                │
   │             │              │──────────────▶│                 │                │
   │             │              │               │    OnNext       │                │
   │             │              │               │────────────────▶│                │
   │             │              │               │                 │   Push Data    │
   │             │              │               │                 │───────────────▶│
   │             │              │               │                 │                │
```

### Step-by-Step Flow

1. **Producer** publishes JSON message to Kafka topic
2. **KafkaFlow Consumer** receives the message
3. **JsonCoreDeserializer** deserializes JSON to typed object
4. **Message Handler** receives typed object, performs business logic
5. **Middleware** receives object via `Publish()`, calls `Subject.OnNext()`
6. **GraphQL Subscription** exposes `IObservable<T>` from Middleware
7. **WebSocket** pushes data to subscribed clients

---

## Components

### 1. Data Model

The data model must be serializable and include JSON property mappings for case-insensitive deserialization.

```csharp
using System.Text.Json.Serialization;

public class GeoLocation
{
    [JsonPropertyName("id")]
    public string Id { get; set; } = Guid.NewGuid().ToString();

    [JsonPropertyName("latitude")]
    public double Latitude { get; set; }

    [JsonPropertyName("longitude")]
    public double Longitude { get; set; }

    [JsonPropertyName("label")]
    public string Label { get; set; } = string.Empty;

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;
}
```

**Key Points:**
- Use `[JsonPropertyName]` for case-insensitive JSON mapping
- Provide default values to handle missing fields
- Keep models simple and focused

---

### 2. Middleware Service (Rx Bridge)

The Middleware uses `Subject<T>` from System.Reactive to bridge the gap between message consumers and GraphQL subscriptions.

```csharp
using System.Reactive.Subjects;

public class Middleware : IDisposable
{
    private readonly Subject<GeoLocation> _geoLocationSubject = new();
    private readonly ILogger<Middleware> _logger;
    private bool _disposed;

    public Middleware(ILogger<Middleware> logger)
    {
        _logger = logger;
    }

    // Exposed to GraphQL Subscription
    public IObservable<GeoLocation> GeoLocationStream => _geoLocationSubject;

    // Called by Kafka Message Handler
    public void Publish(GeoLocation location)
    {
        if (_disposed) return;
        
        _logger.LogInformation("Publishing: {Label}", location.Label);
        _geoLocationSubject.OnNext(location);
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _geoLocationSubject.Dispose();
    }
}
```

**Key Points:**
- Register as **Singleton** (shared state for all subscribers)
- `Subject<T>` is both `IObservable<T>` and `IObserver<T>`
- Exposes `IObservable<T>` for GraphQL subscriptions
- Provides `Publish()` method for message handlers

---

### 3. KafkaFlow Message Handler

The message handler implements `IMessageHandler<T>` and forwards messages to the Middleware.

```csharp
using KafkaFlow;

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
        _logger.LogInformation("Received: {Id}", message.Id);

        // Business logic here (validation, enrichment, etc.)
        if (message.Timestamp == default)
            message.Timestamp = DateTime.UtcNow;

        // Forward to Middleware
        _middleware.Publish(message);

        return Task.CompletedTask;
    }
}
```

**Key Points:**
- Method is `Handle`, not `HandleAsync` (KafkaFlow v4+)
- Return `Task.CompletedTask` for synchronous operations
- Inject Middleware via constructor (DI)

---

### 4. GraphQL Subscription

The subscription resolver exposes the `IObservable<T>` stream from Middleware.

```csharp
using GraphQL.Resolvers;
using GraphQL.Types;

public class GeoLocationSubscription : ObjectGraphType
{
    public GeoLocationSubscription(Middleware middleware)
    {
        Name = "Subscription";

        AddField(new FieldType
        {
            Name = "geoLocationUpdates",
            Type = typeof(GeoLocationType),
            Resolver = new FuncFieldResolver<GeoLocation>(
                context => context.Source as GeoLocation),
            StreamResolver = new SourceStreamResolver<GeoLocation>(
                _ => middleware.GeoLocationStream)
        });
    }
}
```

**Key Points:**
- `StreamResolver` returns `IObservable<T>` for the subscription
- `Resolver` extracts the data from each stream item
- GraphQL handles WebSocket transport automatically

---

### 5. GraphQL Type Definition

```csharp
using GraphQL.Types;

public class GeoLocationType : ObjectGraphType<GeoLocation>
{
    public GeoLocationType()
    {
        Name = "GeoLocation";

        Field(x => x.Id);
        Field(x => x.Latitude);
        Field(x => x.Longitude);
        Field(x => x.Label);
        Field(x => x.Timestamp);
    }
}
```

---

### 6. GraphQL Schema

```csharp
using GraphQL.Types;

public class GeoLocationSchema : Schema
{
    public GeoLocationSchema(IServiceProvider serviceProvider) : base(serviceProvider)
    {
        Query = serviceProvider.GetRequiredService<GeoLocationQuery>();
        Subscription = serviceProvider.GetRequiredService<GeoLocationSubscription>();
    }
}
```

---

## Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| Runtime | .NET 10 | Application framework |
| Message Broker | Apache Kafka | Event streaming |
| Kafka Client | KafkaFlow | High-level Kafka consumer |
| Reactive | System.Reactive | Observable streams (Subject<T>) |
| GraphQL | GraphQL.NET | GraphQL implementation |
| WebSocket | ASP.NET Core | Real-time transport |
| Serialization | System.Text.Json | JSON processing |

### NuGet Packages

```xml
<PackageReference Include="KafkaFlow" Version="4.1.0" />
<PackageReference Include="KafkaFlow.Microsoft.DependencyInjection" Version="4.1.0" />
<PackageReference Include="KafkaFlow.Serializer.JsonCore" Version="4.1.0" />
<PackageReference Include="GraphQL" Version="8.*" />
<PackageReference Include="GraphQL.Server.Transports.AspNetCore" Version="8.*" />
<PackageReference Include="GraphQL.Server.Ui.GraphiQL" Version="8.*" />
<PackageReference Include="System.Reactive" Version="6.1.0" />
```

---

## Implementation Guide

### Step 1: Project Setup

```bash
dotnet new web -n MyProject
cd MyProject
dotnet add package KafkaFlow
dotnet add package KafkaFlow.Microsoft.DependencyInjection
dotnet add package KafkaFlow.Serializer.JsonCore
dotnet add package GraphQL
dotnet add package GraphQL.Server.Transports.AspNetCore
dotnet add package GraphQL.Server.Ui.GraphiQL
dotnet add package System.Reactive
```

### Step 2: Configure Services (Program.cs)

```csharp
using GraphQL;
using KafkaFlow;
using KafkaFlow.Serializer;

var builder = WebApplication.CreateBuilder(args);

// 1. Register Middleware as Singleton
builder.Services.AddSingleton<Middleware>();

// 2. Configure KafkaFlow
builder.Services.AddKafka(kafka => kafka
    .AddCluster(cluster => cluster
        .WithBrokers(new[] { "localhost:9094" })
        .CreateTopicIfNotExists("my-topic", 1, 1)
        .AddConsumer(consumer => consumer
            .Topic("my-topic")
            .WithGroupId("my-consumer-group")
            .WithAutoOffsetReset(AutoOffsetReset.Latest)
            .AddMiddlewares(middlewares => middlewares
                .AddSingleTypeDeserializer<GeoLocation, JsonCoreDeserializer>()
                .AddTypedHandlers(h => h.AddHandler<GeoLocationMessageHandler>())
            )
        )
    )
);

// 3. Register GraphQL
builder.Services.AddSingleton<GeoLocationType>();
builder.Services.AddSingleton<GeoLocationQuery>();
builder.Services.AddSingleton<GeoLocationSubscription>();
builder.Services.AddSingleton<GeoLocationSchema>();

builder.Services.AddGraphQL(options => options
    .AddSchema<GeoLocationSchema>()
    .AddSystemTextJson()
    .AddGraphTypes(typeof(GeoLocationSchema).Assembly));

var app = builder.Build();

// 4. Configure Middleware Pipeline
app.UseWebSockets();
app.UseGraphQL<GeoLocationSchema>("/graphql");
app.UseGraphQLGraphiQL("/ui/graphiql");

// 5. Start KafkaFlow
var kafkaBus = app.Services.CreateKafkaBus();
await kafkaBus.StartAsync();

await app.RunAsync();
await kafkaBus.StopAsync();
```

### Step 3: Create Directory Structure

```
KafkaGraphQL/
├── Models/
│   └── GeoLocation.cs
├── Services/
│   ├── Middleware.cs
│   └── GeoLocationMessageHandler.cs
├── GraphQL/
│   ├── GeoLocationType.cs
│   ├── GeoLocationQuery.cs
│   ├── GeoLocationSubscription.cs
│   └── GeoLocationSchema.cs
├── Program.cs
└── appsettings.json
```

---

## Configuration

### appsettings.json

```json
{
  "Kafka": {
    "BootstrapServers": "localhost:9094",
    "GroupId": "geo-location-consumer-group",
    "Topic": "geo-locations"
  },
  "Kestrel": {
    "Endpoints": {
      "Http": {
        "Url": "http://0.0.0.0:5000"
      }
    }
  }
}
```

### Docker Compose (Kafka)

```yaml
services:
  kafka:
    image: apache/kafka:latest
    ports:
      - "9094:9094"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://localhost:9094
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
```

---

## Testing

### GraphQL Subscription Query

```graphql
subscription {
  geoLocationUpdates {
    id
    latitude
    longitude
    label
    timestamp
  }
}
```

### Sample Kafka Message

```json
{
  "id": "loc-001",
  "latitude": 52.2297,
  "longitude": 21.0122,
  "label": "Warsaw"
}
```

### Test Endpoint (Development)

Add a test endpoint to bypass Kafka during development:

```csharp
app.MapGet("/test", (Middleware middleware) =>
{
    middleware.Publish(new GeoLocation
    {
        Label = "Test Location",
        Latitude = 52.2297,
        Longitude = 21.0122
    });
    return Results.Ok("Published");
});
```

---

## Extending the System

### Adding New Message Types

1. Create a new model with `[JsonPropertyName]` attributes
2. Create a new `IMessageHandler<T>` implementation
3. Add a new `Subject<T>` in Middleware (or create a new Middleware)
4. Create GraphQL type and subscription field
5. Register in KafkaFlow with `AddHandler<T>()`

### Multiple Topics

```csharp
.AddConsumer(consumer => consumer
    .Topics("topic-a", "topic-b")
    // ...
)
```

### Message Filtering

Use Rx operators in the subscription:

```csharp
StreamResolver = new SourceStreamResolver<GeoLocation>(_ => 
    middleware.GeoLocationStream
        .Where(x => x.Latitude > 50)  // Filter
        .Throttle(TimeSpan.FromSeconds(1))  // Rate limit
)
```

### Error Handling

```csharp
public void Publish(GeoLocation location)
{
    try
    {
        _geoLocationSubject.OnNext(location);
    }
    catch (Exception ex)
    {
        _logger.LogError(ex, "Failed to publish");
        // Don't call OnError - it terminates the stream
    }
}
```

---

## Summary

This design provides:

- **Decoupled Architecture**: Kafka consumer and GraphQL are independent
- **Real-Time Updates**: WebSocket-based push notifications
- **Type Safety**: Strongly-typed message handlers
- **Scalability**: Can add multiple consumers/handlers
- **Testability**: Can bypass Kafka with test endpoints
- **Extensibility**: Easy to add new message types

The key insight is using `Subject<T>` as the bridge - it acts as both a receiver (from Kafka) and a broadcaster (to GraphQL), keeping the components loosely coupled.
