# GoFlow

GoFlow processes orders for an online shop with five Go services that share no
database. A customer orders; GoFlow reserves stock, charges the customer, confirms
the order and notifies them. If any step fails, the earlier ones are undone.

It is built around the hard parts of such a system, and tests each of them on real
infrastructure:

- **Stock is never oversold,** however many customers want the last unit.
- **Nobody is charged twice,** even when the payment provider times out.
- **A repeated request creates one order.**
- **Events are not lost** when a service, the database or Kafka goes down.
- **Duplicate events have no second effect.**

Payments and emails are simulated: no money moves and no email is sent.

## Quick start

You need Docker with Compose v2, GNU Make and Go 1.27.5+.

```bash
make up
```

This generates secrets into `.env`, builds everything and waits until it is healthy.

```bash
make e2e-test
```

The API is at http://localhost:8080. [API_REFERENCE.md](docs/API_REFERENCE.md) has
examples with curl.

## How it works

```mermaid
flowchart LR
  Client --> Gateway
  Gateway --> Order & Inventory & Payment & Notification
  Order <--> Kafka
  Inventory <--> Kafka
  Payment <--> Kafka
  Kafka <--> Notification
```

| Service | Job |
|---|---|
| Gateway | Accounts, tokens, rate limits, routing |
| Order | Orders, and the saga that drives them |
| Inventory | Products, stock, reservations |
| Payment | Simulated payments, refunds, reconciliation |
| Notification | Messages to customers |

**Communication.** Clients use HTTP through the gateway. Between services, orders
move forward through Kafka events, so a service that is down only delays them. The
one exception is the price lookup while an order is placed.

**The saga.** The order service asks inventory to reserve, payment to charge, then
inventory to confirm. If payment fails, it asks inventory to release. If the
reservation has expired by the time payment succeeds, it asks for a refund. A step
that gets no answer is asked again, and is never assumed to have failed.
[SAGA_WORKFLOW.md](docs/SAGA_WORKFLOW.md) has the state machine.

**Failures.** A state change and its events are committed together (outbox), and
an event is recorded together with its effect (inbox). A crash at any point leads
to a repeat, never to a loss, and repeats have no effect. Events that cannot be
processed go to a dead-letter topic and can be replayed.

**Why this design?** Services that own their data can fail and be changed
independently, but give up transactions across them. The saga, outbox and inbox
are the price for that. For a small shop, one service with one database would be the
better choice. [TRADEOFFS.md](docs/TRADEOFFS.md) goes through the decisions.

## Tests

| Command | Tests | Needs |
|---|---|---|
| `make test` | Rules, without infrastructure | nothing |
| `make integration-test` | Each service on real MongoDB, Kafka and Redis, including races | `make infra` |
| `make e2e-test` | The platform through its API | `make up` |
| `make fault-test` | Killing and stopping containers while orders come in, about 6 minutes | `make up` |
| `make load-test PROFILE=normal` | Load with k6 | `make up` |

Results are in [TESTING.md](docs/TESTING.md).

## Looking inside

| What | How |
|---|---|
| Dashboards | http://localhost:3000, user `admin`, password in `.env` |
| Traces of single orders | http://localhost:16686 |
| Metrics and alerts | http://localhost:9090 |
| Logs | `make logs` |
| Dead letters | `make dlq-list` |

To watch the events of a topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic goflow.order.events.v1 --from-beginning
```

To see how far each service has read:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```

## Is it ready for production?

Not as it stands. Kafka and the traffic between services have no encryption or
authentication, and MongoDB and Kafka run as single nodes.
[SECURITY.md](docs/SECURITY.md#what-is-missing-for-production) and
[DEPLOYMENT.md](docs/DEPLOYMENT.md#towards-production) list what is missing.

## Documentation

[Architecture](docs/ARCHITECTURE.md) ·
[System design](docs/SYSTEM_DESIGN.md) ·
[Saga](docs/SAGA_WORKFLOW.md) ·
[Database](docs/DATABASE_DESIGN.md) ·
[Events](docs/EVENT_CATALOG.md) ·
[API](docs/API_REFERENCE.md) ·
[Security](docs/SECURITY.md) ·
[Observability](docs/OBSERVABILITY.md) ·
[Testing](docs/TESTING.md) ·
[Deployment](docs/DEPLOYMENT.md) ·
[Failure recovery](docs/FAILURE_RECOVERY.md) ·
[Trade-offs](docs/TRADEOFFS.md) ·
[Status](docs/PROJECT_STATUS.md) ·
[Changelog](CHANGELOG.md)

MIT license.
