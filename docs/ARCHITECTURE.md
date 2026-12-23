# Architecture

## Overview

```mermaid
flowchart LR
  Client -->|HTTPS/JSON| GW[Gateway<br/>accounts, rate limits]
  GW --> O[Order<br/>saga orchestrator]
  GW --> I[Inventory]
  GW --> P[Payment]
  GW --> N[Notification]
  O -->|prices, HTTP| I
  O & I & P & N <-->|events| K[(Kafka)]
  GW --- MG[(goflow_gateway)]
  O --- MO[(goflow_order)]
  I --- MI[(goflow_inventory)]
  P --- MP[(goflow_payment)]
  N --- MN[(goflow_notification)]
  GW & O & I -.cache, limits.- R[(Redis)]
```

## Who does what

| Service | Decides about | Database collections | Publishes to |
|---|---|---|---|
| Gateway | Who is calling, how often, where a request goes | `users`, `sessions` | nothing |
| Order | Orders, prices at order time, saga progress | `orders`, `sagas`, `idempotency_keys` | `goflow.order.events.v1` |
| Inventory | Products, stock, reservations | `products`, `stock`, `reservations`, `adjustments` | `goflow.inventory.events.v1` |
| Payment | Payments, refunds, reconciliation | `payments`, `simulated_provider` | `goflow.payment.events.v1` |
| Notification | Who is told what, on which channel | `notifications`, `recipients`, `recorded_emails` | `goflow.notification.events.v1` |

The last four also have `outbox`, `inbox` and `leases`.

**Database ownership is enforced, not just agreed.** Each service logs in as a
MongoDB user that can open only its own database. A test checks all 20 pairs.

## How services talk

| Style | Used for | Why |
|---|---|---|
| HTTP through the gateway | Client requests | The client waits for an answer |
| Events through Kafka | Everything that moves an order forward | Works while the other side is down |
| HTTP, order to inventory | Prices while placing an order | The customer must see the total at once |

The price call is the only synchronous dependency between services. It uses a
service token, a 2 s timeout, one retry and a circuit breaker. If inventory is
down, new orders get a 503; orders already accepted carry on.

## The patterns, and where they live

| Pattern | Problem it solves | Code |
|---|---|---|
| Saga orchestration | No transaction spans four databases | `services/order/internal/domain/saga.go` |
| Transactional outbox | MongoDB and Kafka cannot commit together | `pkg/messaging/outbox.go` |
| Inbox | Kafka delivers some events twice | `pkg/messaging/consumer.go` |
| Idempotency key | Clients repeat requests after timeouts | `services/order/internal/app/app.go` |
| Conditional stock updates | Two orders want the last unit | `services/inventory/internal/store/store.go` |
| Claim with a lease | A worker dies halfway through a payment | `services/payment/internal/store/store.go` |
| Cache-aside with tombstones | A slow reader stores an outdated value | `pkg/cache/cache.go` |

[SYSTEM_DESIGN.md](SYSTEM_DESIGN.md) explains how each works and
[TRADEOFFS.md](TRADEOFFS.md) what it costs.

## Code structure

Each service is a Go module: `cmd/` wires it, `internal/domain` holds rules
without I/O, `internal/store` the database, `internal/api` HTTP and Kafka
handlers. `contracts/` holds what services agree on: event types, the event JSON
schema and the OpenAPI document. `pkg/` holds plumbing without business types.
