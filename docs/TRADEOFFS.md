# Trade-offs

| Decision | Gained | Paid |
|---|---|---|
| Orchestrated saga, in the order service | The whole workflow is one state machine in one file, tested exhaustively | The order service knows all steps |
| Synchronous price lookup | The customer sees the total at once; no copy of the catalogue to keep in sync | No new orders while inventory is down |
| Outbox by polling instead of change streams | Simple, and restarts need no saved position | A steady trickle of small queries |
| One publisher per service | Events of an order stay in sequence | Publishing does not scale with instances; up to 10 s pause if the publisher dies |
| At-least-once plus inbox | Works with any database and survives every crash point | One extra write per event |
| Pause a partition while the database is down | No false dead letters | Other orders in that partition wait too |
| MongoDB transactions for stock | All-or-nothing across products, together with the event | Orders for the same product take turns; see the numbers in [TESTING.md](TESTING.md) |
| Payments settled by a polling worker | One path for new, retried and unclear payments | Two extra writes per payment |
| Email address inside OrderCreated | Notification needs no access to accounts | Personal data in Kafka for 7 days |
| Accounts inside the gateway | No sixth service | The gateway has a database; a real product would use an identity provider |
| Shared `pkg/` for outbox, inbox, HTTP and startup | The hard parts exist once and are tested once | A change there touches all services |
| 24-hour idempotency keys | Bounded storage | A retry after more than a day creates a second order |
| Rate limiter counts live in an evictable cache | One Redis | Under memory pressure a limit may reset early |

## Deliberately left out

- **Cancelling after payment, returns, partial shipping.** Each needs business rules
  nobody has defined.
- **Kubernetes manifests.** Compose is what is tested.
- **A real payment or email provider.** Both sit behind an interface.
- **Schema registry.** One repository holds all producers and consumers, and a test
  compares code and schema.
