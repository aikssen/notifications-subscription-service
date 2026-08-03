# Subscriptions Mock Server

Mock HTTP service used to simulate the **Subscriptions Service** and **Webhook endpoints** for the **Notifications Dispatch Service** during local development and technical evaluation.

This service allows:
- Resolving subscriptions dynamically from a database
- Simulating webhook delivery (success and failure scenarios)
- Publishing test events to Kafka to trigger the dispatch workflow end-to-end

---

## Purpose

This mock server exists to **decouple the dispatch-service from external dependencies** during development and testing.

It replaces:
- The real Subscriptions Service
- External client webhooks
- Manual Kafka producers

With a **controlled, observable, and reproducible environment**.

---

## Responsibilities

The service provides the following capabilities:

1. **Subscription Resolution**
   - Resolve active subscriptions by `client_id` and `event_type`
   - Backed by a PostgreSQL database

2. **Webhook Simulation**
   - Acts as a webhook endpoint
   - Uses `?status=200` or `?status=500` for deterministic outcomes

3. **Kafka Event Publishing**
   - Publishes raw events to Kafka (`notifications.dispatch`)
   - Used to trigger the dispatch-service workflow

---

## Available Endpoints

### `GET /subscriptions/resolve`

Resolves a subscription for a given client and event type.

**Query parameters**
```http
client_id=<uuid>
event_type=<string>
```

Response (200)
```
{
  "subscription_id": "20000000-0000-4000-8000-000000000001",
  "client_id": "10000000-0000-4000-8000-000000000001",
  "status": "active",
  "webhook_url": "http://localhost:3001/subscriptions/webhook",
  "http_method": "POST",
  "expected_status": 201,
  "event_type": "payment.succeed",
  "created_at": "2026-05-18T16:00:00Z",
  "updated_at": "2026-05-18T16:00:00Z"
}
```

Response (404)

Returned when no active subscription exists.


### `POST /subscriptions/webhook`

Webhook endpoint used by the dispatch-service.

Behavior
- Logs request URL, headers, and body
- `?status=200` (default) → delivery success
- `?status=500` → delivery failure

This enables testing retry and failure handling logic.

### `POST /subscriptions/kafka`

Publishes a raw event directly to Kafka.

Request body
```
{
  "event_id": "00000000-0000-4000-8000-000000000001",
  "client_id": "10000000-0000-4000-8000-000000000001",
  "event_type": "credit_card_payment",
  "event_payload": {
    "content": "Credit card payment received for $150.00"
  },
  "dispatch_source": "SYSTEM",
  "timestamp": "2026-01-25T16:00:00Z"
}
```

Response OK
```
{
	"status": "sent"
}
```

Behavior
- Sends the payload as-is to Kafka
- Topic: notifications.dispatch


## Architecture Notes
- Built with Express
- Uses KafkaJS as Kafka client
- Uses pg for PostgreSQL access
- Designed as a driving adapter in a hexagonal architecture
- Not intended for production use

## Environment Variables

Create a .env file or export the following variables:

```
SUBSCRIPTIONS_PORT=3001

DATABASE_URL=postgresql://notifications_user:notifications_pass@localhost:5432/notifications

KAFKA_BROKERS=localhost:9092
KAFKA_CLIENT_ID=subscriptions-mock
KAFKA_TOPIC=notifications.dispatch
```

## Running the Server

Install dependencies
```
pnpm install
```
Start in development mode
```
pnpm run dev
```

Build and run the compiled service
```
pnpm run build
pnpm start
```

Expected output:
```
========= MOCK SERVER STARTED =============
 Kafka producer connected
 Subscriptions mock server running on port 3001
```

## Typical Local Workflow
1.	Start infrastructure
    - PostgreSQL (Docker)
    - Kafka (Docker)
2.	Start the mock server
```
pnpm run dev
```
3.	Start notifications-dispatch-service
4.	Publish an event
```
POST /subscriptions/kafka
```
5.	Observe:
- Kafka consumption
- Notification dispatch attempts
- Webhook success/failure behavior
- Database state changes

## Important Notes
- This service is intentionally simple
- Error handling is minimal by design
- Logging is verbose to maximize observability
- Webhook outcomes are selected explicitly through the `status` query parameter

## Not in Scope
- Authentication / authorization
- Production-grade schema validation
- Idempotency guarantees
- Production-grade error handling

## Summary

This mock server enables:

- End-to-end testing
- Deterministic failure scenarios
- Fast local iteration
- Clear separation of concerns

It is a development and evaluation tool, not a production service.
