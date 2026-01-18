# Outbox Pattern with CDC

Implementation of the Outbox Pattern with Change Data Capture using PostgreSQL logical replication and Kafka.

## How It Works

1. **Orders Service** - When an order is created, it saves the order to the `orders` table and simultaneously saves an event payload to the `orders_outbox` table (both in the same transaction).

2. **CDC Service** - Starts PostgreSQL logical replication to monitor the `orders_outbox` table via Write-Ahead Log (WAL). When a new entry is detected in the WAL, it parses the event tuple and publishes it to Kafka.

3. **Notifications Service** - Subscribes to Kafka and consumes the events, then stores notifications in its database.

This ensures reliable event delivery: if Kafka is unavailable, events remain in `orders_outbox` and can be retried later.

## Prerequisites

- Docker and Docker Compose
- Go 1.21+

## Setup

1. Start infrastructure:

```bash
docker-compose up -d
sleep 15
```

2. Create databases:

```bash
./scripts/setup-databases.sh
```

3. Create Kafka topic:

```bash
./scripts/create-kafka-topic.sh
```

4. Setup environment variables:

```bash
./scripts/setup-env.sh
```

## Running

Start all three services in separate terminals:

Terminal 1 - CDC Service:

```bash
go run main.go
```

Terminal 2 - Orders Service:

```bash
cd orders-service && go run main.go
```

Terminal 3 - Notifications Service:

```bash
cd notifications-service && go run main.go
```

## Testing

Create an order:

```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": 123,
    "amount": 99.99,
    "items": [
      {
        "product_id": 1,
        "quantity": 2,
        "price": 49.99
      }
    ],
    "meta": {
      "source": "web"
    }
  }'
```

Check notifications:

```bash
docker exec -it postgres_cdc psql -U postgres -d notificationsdb -c "SELECT * FROM notifications;"
```

## API Endpoints

- `POST /orders` - Create a new order
- `GET /orders/{id}` - Get order by ID
- `GET /health` - Health check

## Cleanup

Stop services and remove containers:

```bash
docker-compose down
```
