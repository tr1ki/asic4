# Assignment 4 — Advanced Programming 2

Simple microservices project with Redis caching, RabbitMQ messaging, retries, and adapter pattern.

## Architecture

```
┌──────────────┐     ┌──────────────┐     ┌────────────────────┐
│  order-service│     │payment-service│    │notification-service│
│   (HTTP API)  │     │  (HTTP API)   │    │  (background worker)│
└──────┬───────┘     └──────┬────────┘    └────────┬───────────┘
       │                    │                      │
       │  cache-aside       │  publish event       │  consume event
       ▼                    ▼                      ▼
┌──────────────┐     ┌──────────────┐      ┌──────────────┐
│    Redis      │     │   RabbitMQ   │      │    Redis     │
│  (cache +     │     │  (messages)  │      │ (idempotency)│
│  idempotency) │     └──────────────┘      └──────────────┘
└──────────────┘
```

## How it works

### Cache-Aside (Order Service)

When someone requests `GET /orders/1`:

1. Check Redis for key `order:1`
2. If found → return cached data (fast!)
3. If not found → get from fake DB → save to Redis with TTL → return data

### TTL (Time To Live)

Cache entries expire after 5 minutes. This prevents stale data from living forever. You can change it via `CACHE_TTL` env var.

### Cache Invalidation

When order status changes (`PUT /orders/1?status=paid`):

1. Update the order in fake DB
2. Delete cache key `order:1` from Redis (`DEL order:1`)
3. Next GET will fetch fresh data from DB and re-cache it

### Background Worker (Notification Service)

Notification service doesn't have an HTTP server. It just:

1. Listens to `payments` queue in RabbitMQ
2. When a payment event arrives → sends email
3. This is a background worker — it runs independently

Why separate service? Because email sending can be slow or fail. We don't want to block the payment API while waiting for email.

### Adapter Pattern

```go
type EmailSender interface {
    Send(to, message string) error
}
```

Two implementations:

- **MockSender** — simulates latency + random errors (for testing)
- **RealSender** — fake implementation without real SMTP (shows the pattern)

Selected via `PROVIDER_MODE` env var (`mock` or `real`).

### Retries + Exponential Backoff

If `Send()` fails, we retry 3 times with increasing delays:

| Retry | Delay |
|-------|-------|
| 1     | 2s    |
| 2     | 4s    |
| 3     | 8s    |

Each delay doubles — that's exponential backoff. It gives the failing service time to recover.

### Idempotency

Before sending email, notification service checks Redis:

- Key: `payment:<payment_id>`
- If key exists → skip (already processed)
- If not → send email → set key `payment:<payment_id>` = `sent`

This prevents duplicate emails if the same event is delivered twice (RabbitMQ can redeliver).

## Project Structure

```
.
├── docker-compose.yml
├── .env
├── README.md
├── order-service/
│   ├── Dockerfile
│   ├── go.mod
│   └── main.go          # HTTP API + Redis cache
├── payment-service/
│   ├── Dockerfile
│   ├── go.mod
│   └── main.go          # HTTP API + RabbitMQ publish
└── notification-service/
    ├── Dockerfile
    ├── go.mod
    └── main.go          # Background worker + adapter + retries + idempotency
```

## Run

```bash
docker-compose up --build
```

## Test

```bash
# get order (first time — cache miss, second time — cache hit)
curl http://localhost:8081/orders/1

# update order status (invalidates cache)
curl -X PUT "http://localhost:8081/orders/1?status=paid"

# make payment (publishes to RabbitMQ, notification worker picks it up)
curl -X POST "http://localhost:8082/pay?order_id=1&amount=500"

# list all orders
curl http://localhost:8081/orders
```

## Env Variables

| Variable        | Default                              | Description          |
|-----------------|--------------------------------------|----------------------|
| REDIS_ADDR      | redis:6379                           | Redis address        |
| RABBITMQ_URL    | amqp://guest:guest@rabbitmq:5672/    | RabbitMQ URL         |
| CACHE_TTL       | 5m                                   | Cache TTL duration   |
| MAX_RETRIES     | 3                                    | Max retry attempts   |
| PROVIDER_MODE   | mock                                 | mock or real sender  |
