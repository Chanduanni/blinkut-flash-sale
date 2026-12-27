# Architecture

```mermaid
flowchart LR
  C[Client] --> G[nginx gateway]
  G --> I[inventory]
  G --> K[checkout]
  G --> R[catalog]
  K --> I
  K --> P[mock payment]
  P -- signed webhook --> K
  I --> DB[(PostgreSQL)]
  K --> DB
  DB --> W[worker: outbox relay + consumer]
  W --> S[(Redis Streams + read model)]
  S --> R
```

## Data model
- `stock(store_id, product_id, available >= 0)`
- `reservations(id, store_id, product_id, user_id, qty, status, expires_at)`: HELD -> CONFIRMED / RELEASED / EXPIRED
- `orders(id, reservation_id unique, user_id, idem_key, status)`: PENDING_PAYMENT -> PAID -> CONFIRMED / FAILED / REFUND_REQUIRED
- `users(id, token)`, `outbox(id, topic, key, payload, published)`

## Consistency model
- Stock is strongly consistent: one conditional `UPDATE ... WHERE available >= qty`, protected by the row lock and a CHECK constraint.
- The catalog read model is eventually consistent, updated from events.
- Events are written in the same transaction as the state change (outbox), delivered at least once; consumers skip older or repeated event ids.

## Saga
Reserve (TTL 120 s) -> pay -> webhook -> confirm. Payment failure or 60 s timeout releases the stock. Paid but expired hold becomes REFUND_REQUIRED. A sweeper retries confirmation.

## Event schemas
Stream `events`, fields `id, topic, key, payload` (JSON).

| Topic | Key | Payload |
|---|---|---|
| `inventory.stocked`, `.reserved`, `.released`, `.confirmed` | `store:product` | `reservation_id, store_id, product_id, qty, available` (null on confirmed) |
| `order.paid`, `.confirmed`, `.failed`, `.refund_required` | order id | `order_id, reservation_id` |

Payment webhook body: `{"event_id","order_id","status":"succeeded"|"failed"}` with header `X-Signature: t=..,v1=..`.

## Why Redis Streams
One small dependency that gives ordered streams and consumer groups. Kafka would scale further but is heavy for one small server.

## Trade-offs and limits
- All services run on one server and share one PostgreSQL instance. Checkout writes to the shared outbox table.
- One relay and one consumer keep ordering simple but limit throughput.
- The mock payment remembers requests in memory only.
- A malformed event would block the consumer (no dead-letter queue).
- Plain HTTP on the demo link.

## What breaks first at 10x
Likely lock contention on the hot product's stock row and the database connection pool. Next steps: a waiting room in front of reserve, Redis admission counters, and separate databases.
