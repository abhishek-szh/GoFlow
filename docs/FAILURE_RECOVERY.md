# Failure recovery

## What recovers by itself

| Failure | Customers notice | Afterwards |
|---|---|---|
| A service crashes or restarts | Errors from that service; repeat with the same key | Work resumes from the database and Kafka |
| MongoDB is down | 5xx; not ready | Consumers waited and carry on; nothing is dead-lettered |
| Kafka is down | Orders are accepted but stay PENDING | The outbox publishes everything |
| Redis is down | Sign-in answers 503, the rest is slower | Back at once |
| Payment provider is down or unclear | The order stays PAYMENT_PENDING | Settled after asking the provider |
| An event or answer is lost | The order waits | The saga asks again after 5 minutes |
| Inventory freezes | New orders answer 503 | Waiting requests are processed |

After a crash, Kafka gives the partitions of the dead instance to others after 15 s,
so allow about half a minute.

## What needs a person

### Dead letters

Alert: DeadLetters. An event could not be processed, so an order may be stuck.

1. List them:
   ```bash
   go run ./tools/cmd/dlq list
   ```
2. Read the error and fix the cause: a bug, missing data, an invalid event.
3. Replay one event, or all with `--all`:
   ```bash
   go run ./tools/cmd/dlq replay <event-id>
   ```

Replaying is safe. Services that already processed the event skip it, and the failed
one tries again. Dead letters stay listed for 30 days as a record. A record that is
not valid JSON has no event ID and cannot be replayed.

### Stuck sagas

Alert: SagasStuck. Another service keeps not answering.

```bash
docker compose exec mongodb sh -c 'mongosh -u root -p "$MONGO_INITDB_ROOT_PASSWORD" --quiet goflow_order --eval "db.sagas.find({retryCount:{\$gte:2}, nextCheckAt:{\$exists:true}})"'
```

`step` names the service to look at: RESERVING, CONFIRMING and RELEASING mean
inventory, PROCESSING and REFUNDING mean payment. Check its logs and dead letters.
Once it answers, the saga goes on. Do not edit an order or saga by hand.

### Unsettled payments

Alert: PaymentsUnsettled. The provider gives no clear answer. The service keeps
asking. Look at `lastError` in `payments`. **Never mark such a payment as failed**
without checking with the provider: the customer may have been charged.

### Outbox backlog and consumer lag

Is Kafka up? If yes, look for `background task failed` in the service's log, or for
`event processing failed` for a consumer. If the service is simply too slow, add
instances, up to 6.

## Orphaned transactions

A service that is killed in the middle of a transaction leaves it open on MongoDB.
Anything it touched, such as an idempotency key, is blocked until MongoDB drops it.
The default is 60 s, during which that customer's retries time out. The fault tests
uncovered this. GoFlow sets `transactionLifetimeLimitSeconds=15`, because none of its
transactions takes longer.

## Replaying a topic from the start

Consumers can be reset with Kafka's tools while the service is stopped. The inbox
recognises events for 30 days and topics are kept for 7, so already processed events
have no second effect:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group goflow-notification --reset-offsets --to-earliest --all-topics --execute
```
