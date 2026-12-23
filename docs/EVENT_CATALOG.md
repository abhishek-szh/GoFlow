# Event catalogue

The schema is [`contracts/schemas/events.v1.schema.json`](../contracts/schemas/events.v1.schema.json),
the Go types are in `contracts/events`. A test checks that they agree.

## Envelope

```json
{
  "eventId": "0197…", "eventType": "PaymentSucceeded", "eventVersion": 1,
  "aggregateId": "<order ID>", "aggregateType": "order",
  "correlationId": "<request ID that placed the order>", "causationId": "<event that led to this one>",
  "timestamp": "2026-12-22T12:00:00Z", "producer": "payment",
  "payload": { }
}
```

The Kafka key is `aggregateId`. Headers carry the W3C trace context.

## Topics

Each has 6 partitions and is kept 7 days, dead letters 30 days.

| Topic | Event | Meaning | Consumed by |
|---|---|---|---|
| `goflow.order.events.v1` | OrderCreated | An order was accepted | notification |
| | InventoryReservationRequested | Hold stock for all items | inventory |
| | InventoryConfirmationRequested | The held stock is sold | inventory |
| | InventoryReleaseRequested | Return the held stock | inventory |
| | PaymentRequested | Charge the total once | payment |
| | PaymentRefundRequested | Return the money | payment |
| | OrderConfirmed, OrderRejected, OrderFailed, OrderCancelled | Final outcome | notification |
| `goflow.inventory.events.v1` | InventoryReserved, InventoryReservationFailed | Answer to a reservation request | order |
| | InventoryConfirmed, InventoryConfirmationFailed | Answer to a confirmation request | order |
| | InventoryReleased | Stock was returned, on request or by expiry | order |
| `goflow.payment.events.v1` | PaymentSucceeded, PaymentFailed | Final answer to a payment request | order, notification |
| | PaymentRefunded | The money was returned | order |
| `goflow.notification.events.v1` | NotificationRequested, NotificationSent, NotificationFailed | Progress of one message | nobody yet |
| `goflow.dead-letter.v1` | any | An event a service could not process | operators |

The "…Requested" events are commands: exactly one service acts on each and
answers. Asked twice, it answers twice and acts once.

## Compatibility

- Consumers ignore unknown fields and event types.
- Adding an optional field keeps version 1.
- Removing, renaming or changing the meaning of a field needs a new `.v2` topic.
  Producers write to both until all consumers have moved.
- A consumer dead-letters versions it does not know.
