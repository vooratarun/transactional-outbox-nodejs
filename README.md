# Transactional Outbox — Node.js, PostgreSQL, Kafka

A runnable reference project demonstrating:
- Atomic order + outbox-event inserts in one PostgreSQL transaction.
- Multiple outbox workers coordinated with `FOR UPDATE SKIP LOCKED`.
- Lease-based recovery after worker crashes.
- Kafka publishing with the aggregate ID as the message key.
- Retry/backoff and consumer-side inbox idempotency example.

## Requirements

- Node.js 18+
- PostgreSQL 13+
- Kafka broker

## Setup

1. Create a database named `ecommerce`.
2. Apply the schema:

   ```bash
   psql "$DATABASE_URL" -f sql/schema.sql
   ```

3. Copy `.env.example` to `.env` and adjust credentials/brokers.
4. Install dependencies:

   ```bash
   npm install
   ```

5. Start the API:

   ```bash
   npm run start:api
   ```

6. Start one or more workers (each in a separate process):

   ```bash
   npm run start:worker
   ```

Create an order:

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"11111111-1111-4111-8111-111111111111","amount":99.50}'
```

Kafka topic: `orders.events` (create it in Kafka or enable broker auto-topic creation).

## Important delivery semantics

This design is **at-least-once**. A worker can publish to Kafka and crash before marking the row as published, causing a duplicate publication after lease expiry. Consumers must be idempotent. `enable.idempotence` in KafkaJS protects producer retries within Kafka's producer protocol; it does not make the PostgreSQL + Kafka dual write atomic.

The worker claims one event at a time in this teaching example. The claim query prevents a later version of the same aggregate from being claimed while an earlier event is not yet `PUBLISHED`. Events for different aggregates can be processed by different workers.

The lease should be comfortably longer than expected publish latency. For workloads with variable latency, implement lease renewal or a heartbeat. The ownership check on updates prevents an expired worker from overwriting a newer worker's claim, but cannot prevent a stale worker from having already sent a Kafka message.

For strict ordering, keep all events for an aggregate on the same Kafka partition (use `aggregate_id` as key), preserve aggregate versions, and make consumers validate/deduplicate versions. Operationally monitor old pending events, expired leases, retries, and dead-letter events.

## Consumer inbox

`src/consumer/inbox.example.js` shows the transaction pattern for recording an event ID and applying a database change atomically. Adapt its business SQL and validate the event schema for your service.

## Production hardening

- Add authentication, validation, request idempotency, and graceful shutdown.
- Add a bounded worker concurrency/batch strategy and lease renewal.
- Add max-attempt handling and alerting for `DEAD` events.
- Archive/delete published rows based on a retention policy.
- Ensure consumer side effects are transactional or have their own idempotency mechanism.
