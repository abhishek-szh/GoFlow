# Testing

| Suite | What it proves | Command |
|---|---|---|
| Unit | Money, state machines, validation, tokens, access rules, templates, contracts | `make test` |
| Integration | Each service on real MongoDB, Kafka and Redis, mostly under concurrency | `make integration-test` |
| End to end | The platform through its public API, every answer checked against the OpenAPI document | `make e2e-test` |
| Fault injection | Correct results while parts are killed or stopped | `make fault-test` |
| Load | Speed, and correctness afterwards | `make load-test PROFILE=…` |

Integration tests create their own databases and topics and remove them. The end to
end and fault tests use the running platform and leave their orders behind.

## Where to find the important ones

| Guarantee | Test |
|---|---|
| 100 orders at once cannot reserve more than 10 units | `inventory/internal/store`: `TestConcurrentOrdersCannotOversell` |
| 80 customers, 10 units: exactly 10 orders confirmed | `tests/e2e`: `TestManyCustomersCompeteForLimitedStock` |
| 30 identical requests at once create one order | `order/internal/api`: `TestConcurrentDuplicatesCreateOneOrder` |
| All 32,768 sequences of five answers: never confirmed out of order | `order/internal/domain`: `TestSagaNeverConfirmsOutOfOrder` |
| Crash after charging does not charge again | `payment/internal/store`: `TestCrashAfterCharge` |
| Crash during processing loses and repeats nothing | `pkg/messaging`: `TestCrashBeforeCommitIsRetriedByTheNextInstance` |
| Dead letter, fix, replay | `tests/e2e`: `TestDeadLetterReplay` |
| Expired reservation leads to a refund | `tests/fault`: `TestReservationExpiresBeforePayment` |

## Fault injection results

2026-12-22. In each run marked *, 40 orders for 30 units arrive over 4 seconds and
the fault begins after one. Expected and observed every time: 40 orders exist, 30
confirmed, 10 rejected, no stock left over, payments match, all outboxes empty.

| Fault | Result | All orders settled after |
|---|---|---|
| Kill the order service * | PASS | 24.7 s |
| Kill the inventory service * | PASS | 25.8 s |
| Kill the payment service * | PASS | 25 s |
| Kill the gateway * | PASS | 17.5 s |
| Restart four services at once * | PASS | 12.7 s |
| Stop MongoDB for 3 s * | PASS | 10.6 s |
| Restart Kafka * | PASS | 19.3 s |
| Freeze inventory for 8 s * | PASS | 19.1 s |
| Kafka down while ordering | PASS: accepted, PENDING, confirmed after the restart | |
| Redis down | PASS: ordering works, sign-in answers 503 | |
| Reservation expires while payment is down | PASS: refunded, order FAILED, stock back | |
| An answer is lost for good | PASS: the saga asks again | |

The times include 3 to 8 seconds of outage. After a kill, most of the rest is Kafka
waiting 15 s before it gives the dead instance's partitions away.

Not simulated: packet loss and slow links between containers, disk failure, and a
MongoDB or Kafka cluster losing one of several nodes.

## Load results

Measured 2026-12-22 on **one 4-core machine** (Intel Xeon 2.1 GHz, 16 GB) that ran
all 13 containers **and** the load generator, one instance per service, Docker
29.10.1. Read them as a comparison between workloads. They say little about other
hardware.

The table was measured before the last fixes (event order, repeats, notification
addresses). Afterwards only the orders profile was run again: 186 orders/s accepted,
p95 421 ms, no errors, caught up in 155 s.

Reads: 60% product, 20% stock, 10% product list, 10% order list. 50 products, 10
customers, rate limits lifted.

| Profile | Load | Requests/s | Orders/s accepted | Order p50 / p95 / p99 | Read p50 / p95 / p99 | Errors |
|---|---|---|---|---|---|---|
| normal | 100/s, 20% orders, 30 s | 97 | 19 | 19 / 77 / 125 ms | 3 / 12 / 19 ms | 0% |
| sustained | 200/s, 20% orders, 60 s | 196 | 39 | 62 / 147 / 194 ms | 4 / 23 / 38 ms | 0% |
| spike | 50 to 600/s and back, 20% orders | 258 | 51 | 120 / 748 / 1080 ms | 19 / 389 / 693 ms | 0% |
| concurrency | 200 clients without pause, 20% orders | 764 | 156 | 532 / 905 / 1100 ms | 145 / 370 / 503 ms | 0% |
| reads | 50 clients without pause | 1484 | 0 | | 28 / 66 / 89 ms | 0% |
| orders | 50 clients without pause, only orders | 247 | 244 | 184 / 317 / 386 ms | | 0% |

**Accepting is faster than completing.** An accepted order still needs about 15
transactions. This machine completes roughly 35 to 40 orders/s over a long run.
Above that, orders wait in Kafka and are worked off later:

| Profile | Largest lag (inventory) | Time to catch up afterwards |
|---|---|---|
| normal | 68 events | 26 s, including the 5 s measuring interval |
| sustained | 515 | 39 s |
| spike | 2,219 | 40 s |
| concurrency | 9,832 | 117 s |
| orders | 15,747 | 188 s |

**Afterwards every order was checked.** Of 17,438 orders all were confirmed, each
with one reservation, one payment of the right amount and one charge; the stock of
all 300 products matched the orders to the unit; no saga was open.

Highest usage seen in one sample per run: MongoDB 130% of a core and 810 MB, gateway
86%, Kafka 52% and 706 MB, other services below 60% and 50 MB. MongoDB is the first
limit.

### Improvements made from measurements

| Finding | Change | Before | After |
|---|---|---|---|
| With a backlog, a consumer worked on one partition at a time | Partitions work independently | inventory 49 events/s, lag never cleared | 154 events/s |
| Retries of one customer hung after a service was killed | MongoDB drops orphaned transactions after 15 s | 65 s until all orders were settled | 24.7 s |
| Counting the outbox read the whole collection | Count through the index of pending records | 100 to 200 ms with 50,000 records | 1 ms with 93,000 records |
| Orders waiting in a queue were asked about again and again | First repeat after 5 min instead of 30 s | 5,524 repeats for 9,247 orders | none for 5,935 orders |
| Product reads | Cache | 107 µs per read from MongoDB | 50 µs from Redis (4 parallel readers) |

The cache halves the time of a simple read. Its larger effect is keeping reads off
MongoDB, which orders need: 75% of lookups were hits with mixed load and nearly 100%
with reads only.
