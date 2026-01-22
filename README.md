# Kafka GraphQL Subscription PoC

A proof of concept demonstrating real-time data streaming from Kafka to GraphQL subscriptions using .NET Reactive Extensions (Rx).

> **Design Document**: See [docs/DESIGN.md](docs/DESIGN.md) for detailed architecture and implementation guide.

## Architecture

```
Kafka Topic ─► KafkaFlow Consumer ─► Middleware (Subject<T>) ─► GraphQL Subscription ─► Client
```

- **KafkaFlow Consumer**: Consumes JSON messages from `geo-locations` topic
- **Middleware**: Uses `Subject<GeoLocation>` to bridge Kafka to GraphQL
- **GraphQL Subscription**: Exposes real-time updates via WebSocket

## Prerequisites

- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)
- [Docker](https://www.docker.com/products/docker-desktop)

## Quick Start

### 1. Start Kafka Infrastructure

```bash
docker-compose up -d
```

Wait for Kafka to be healthy (about 30 seconds):

```bash
docker-compose ps
```

### 2. Run the .NET Application

```bash
cd KafkaGraphQL
dotnet run
```

The application will start on `http://localhost:5000`.

### 3. Open GraphiQL UI

Navigate to: http://localhost:5000/ui/graphiql

### 4. Subscribe to GeoLocation Updates

In the GraphiQL UI, enter this subscription:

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

Click the **Play** button to start the subscription.

### 5. Test with Manual Endpoint

Open http://localhost:5000/test in a new browser tab to publish a test message (bypasses Kafka).

### 6. Publish via Kafbat-UI

1. Open Kafbat-UI: http://localhost:8080
2. Navigate to **Topics** → `geo-locations`
3. Click **Produce Message**
4. Send a JSON message:

```json
{
  "id": "loc-001",
  "latitude": 52.2297,
  "longitude": 21.0122,
  "label": "Warsaw"
}
```

You should see the message appear in the GraphiQL subscription!

## Sample Messages

```json
{"latitude": 51.5074, "longitude": -0.1278, "label": "London"}
```

```json
{"latitude": 40.7128, "longitude": -74.0060, "label": "New York"}
```

```json
{"latitude": 35.6762, "longitude": 139.6503, "label": "Tokyo"}
```

## Project Structure

```
├── KafkaGraphQL.slnx           # Solution file
├── docker-compose.yml          # Kafka + Kafbat-UI
├── docs/
│   └── DESIGN.md               # Detailed design document
└── KafkaGraphQL/
    ├── Program.cs              # Application entry point
    ├── appsettings.json        # Configuration
    ├── Models/
    │   └── GeoLocation.cs      # Data model
    ├── Services/
    │   ├── Middleware.cs                   # Rx Subject bridge
    │   └── GeoLocationMessageHandler.cs    # KafkaFlow handler
    └── GraphQL/
        ├── GeoLocationType.cs              # GraphQL type
        ├── GeoLocationQuery.cs             # GraphQL query
        ├── GeoLocationSubscription.cs      # GraphQL subscription
        └── GeoLocationSchema.cs            # Schema definition
```

## Key Technologies

| Component | Technology | Version |
|-----------|------------|---------|
| Runtime | .NET | 10.0 |
| GraphQL | GraphQL.NET | 8.x |
| Kafka Client | KafkaFlow | 4.x |
| Reactive | System.Reactive | 6.x |
| Kafka Broker | Apache Kafka | latest |
| Kafka UI | Kafbat-UI | latest |

## Configuration

Edit `appsettings.json` to change:

```json
{
  "Kafka": {
    "BootstrapServers": "localhost:9094",
    "GroupId": "geo-location-consumer-group",
    "Topic": "geo-locations"
  }
}
```

## Endpoints

| Endpoint | Description |
|----------|-------------|
| http://localhost:5000/ui/graphiql | GraphiQL UI |
| http://localhost:5000/graphql | GraphQL endpoint (HTTP + WebSocket) |
| http://localhost:5000/health | Health check |
| http://localhost:5000/test | Test endpoint (publish without Kafka) |
| http://localhost:8080 | Kafbat-UI |

## Stopping

```bash
# Stop .NET app: Ctrl+C

# Stop Docker containers
docker-compose down

# Stop and remove volumes
docker-compose down -v
```

## Troubleshooting

### Kafka not connecting

Ensure Kafka is healthy before running the .NET app:

```bash
docker-compose logs kafka
```

### No messages appearing

1. Check the topic exists in Kafbat-UI
2. Verify the consumer group in Kafbat-UI → Consumer Groups
3. Check .NET app logs for errors
4. Use `/test` endpoint to verify GraphQL subscription works

### WebSocket connection issues

Ensure you're using `ws://localhost:5000/graphql` for subscriptions (not `http://`).

### JSON case sensitivity

Ensure your JSON properties use **lowercase** names (`latitude`, not `Latitude`). The model uses `[JsonPropertyName]` attributes for case-insensitive mapping.
