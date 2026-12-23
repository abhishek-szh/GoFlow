# System design

What must always hold, and the mechanism behind it.

## Delivery guarantees

GoFlow delivers events **at least once** and makes repeats harmless. It does not
claim exactly-once processing: Kafka's idempotent producer covers only the way
from producer to broker, not the databases on either side.

```mermaid
sequenceDiagram
  participant S as Service A
  participant DA as Database A
  participant K as Kafka
  participant T as Service B
  participant DB as Database B
  S->>DA: transaction: state change + outbox record
  loop every 100 ms, or at once after a commit
    S->>K: publish pending records, wait for all replicas
    S->>DA: mark published
  end
  K->>T: deliver
  T->>DB: transaction: inbox record + effect + own outbox records
  T->>K: commit offset
```

| Crash point | What happens |
|---|---|
| Before A's transaction commits | Nothing happened |
| After it commits, before publishing | The next publisher finds the record |
| After publishing, before marking | Published again; B's inbox skips it |
| During B's transaction | Rolled back, delivered again |
| After B's commit, before the offset | Delivered again; the inbox skips it |

**Outbox.** One instance per service publishes at a time, chosen by a lease in
the database, so that events of one order keep their order. After a
failure everything pending is sent again from the oldest on, 0.1 s later, doubling up
to 10 s, without limit. No event can overtake a failed one. Published records are
deleted after 7 days.

**Inbox.** The event ID is inserted in the same transaction as the effect. Entries
live 30 days, longer than Kafka's 7.

**Order.** All events of an order share a partition key, so events from one
service arrive in sequence. There is no order between topics. The saga therefore
accepts only the answer its current step waits for and ignores the rest.

## Retries and dead letters

| Failure | Reaction |
|---|---|
| Database unreachable | Wait and retry without limit, up to 5 s apart. The event is fine, so it must not be dead-lettered. The partition pauses, which is the backpressure |
| Other error | 5 attempts, 0.2 s doubling, then dead letter |
| Error no retry can fix, such as an invalid payload | Dead letter at once |

A dead letter keeps the original bytes and adds topic, partition, offset,
consumer group, error, attempts and time. See
[FAILURE_RECOVERY.md](FAILURE_RECOVERY.md#dead-letters) for replaying.

## No overselling

For each reservation, one transaction reads the products and stock, decides, and
then for each product runs

```
updateOne({_id, available: {$gte: n}}, {$inc: {available: -n, reserved: +n}})
```

and inserts the reservation and the event.

- Two transactions touching the same product conflict. MongoDB lets one commit
  and the other starts over with fresh numbers.
- The `$gte` filter makes negative stock impossible even if the code around it
  were wrong.
- Products are updated in ID order, so two orders cannot block each other.
- `orderId` is unique, so an order has at most one reservation, ever. That makes
  reserve, confirm and release idempotent.
- A refusal is stored too. An order that was told "no" is not given stock later.

```mermaid
stateDiagram-v2
  [*] --> RESERVED
  [*] --> REJECTED: not enough stock
  [*] --> RELEASED: release arrived first
  RESERVED --> CONFIRMED: sold
  RESERVED --> RELEASED: compensation
  RESERVED --> EXPIRED: 15 minutes passed
```

**Expiry.** A sweeper queries the database every second for due reservations, so
nothing is lost in a restart and several instances can run it. **Policy:** until
the sweeper has actually released a reservation, confirming it still works. After
that, confirmation fails and the saga refunds the payment.

## No duplicate orders

The idempotency record (customer and key, hash of the items, order ID) is
inserted in the same transaction as the order. Of several simultaneous requests
one commits; the others find its record and return the same order. The same key
with other items is a 409. Records live 24 hours; after that a key counts as new.

## No double charging

- `orderId` is unique in `payments`.
- The request is stored as PENDING first. Workers then claim it with a lease and
  talk to the provider outside any transaction.
- The payment ID is the provider's idempotency key.
- **A timeout is not a failure.** From the second attempt on, the worker first
  asks the provider what it did and continues from there.
- An unknown outcome is retried without limit, up to a minute apart, and shows
  up in `goflow_payments_unsettled`. It is never turned into "failed".

New payments, retries, restarts and reconciliation all use this one loop.

## No duplicate notifications

`(orderId, templateId, channel)` is unique. This also covers an outcome that is
announced again under a new event ID, which the inbox cannot recognise. Between
handing a message to the provider and recording that, a crash leads to a second
send; the notification ID is passed along so a provider can drop it.

## Cache

Products (5 min), stock (10 s) and single orders (30 s) are cached on read and
dropped after a write commits. Dropping writes a 5 s tombstone. A reader that
loaded the old value before the write cannot overwrite it, because it stores with
"only if absent".

Decisions never use the cache: reservations and prices for orders read the
database. If Redis fails between a commit and the drop, readers may see the old
value until its TTL ends.

## Rate limits

A token bucket per client in Redis, updated by a script with Redis's own clock,
so all gateways share it. Clients are counted by user ID, or by address without a
token.

| Category | Per minute (default) | If Redis is down |
|---|---|---|
| Sign-in and registration, by address | 20 | Refuse: unlimited guessing is worse than an outage |
| Writes | 120 | Allow: selling matters more |
| Reads | 600 | Allow |

## Timeouts

| What | Limit |
|---|---|
| Request, any service | 15 s |
| Gateway to service | 10 s |
| Order to inventory | 2 s, one retry |
| Payment provider call | 2 s |
| Redis operation | 250 ms |
| Processing one event | 15 s per attempt |
| MongoDB transaction | 15 s, enforced by the server |
| Saga step | 5 min, doubling up to 1 h |
| Shutdown | 15 s to finish open requests |
