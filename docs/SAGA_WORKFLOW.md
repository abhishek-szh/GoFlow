# Saga workflow

The order service drives each order. `sagas` stores the step it waits for, the
number of retries, the last error, the correlation ID and when to ask again.

```mermaid
stateDiagram-v2
  [*] --> RESERVING_INVENTORY: order created
  RESERVING_INVENTORY --> PROCESSING_PAYMENT: InventoryReserved
  RESERVING_INVENTORY --> DONE: InventoryReservationFailed / order REJECTED
  RESERVING_INVENTORY --> RELEASING_INVENTORY: cancelled, or no answer 6 times
  PROCESSING_PAYMENT --> CONFIRMING_INVENTORY: PaymentSucceeded
  PROCESSING_PAYMENT --> RELEASING_INVENTORY: PaymentFailed
  CONFIRMING_INVENTORY --> DONE: InventoryConfirmed / order CONFIRMED
  CONFIRMING_INVENTORY --> REFUNDING_PAYMENT: InventoryConfirmationFailed
  RELEASING_INVENTORY --> DONE: InventoryReleased / order FAILED or CANCELLED
  REFUNDING_PAYMENT --> DONE: PaymentRefunded / order FAILED
```

## Order states

| From | To |
|---|---|
| PENDING | INVENTORY_RESERVED, REJECTED, FAILED, CANCELLED |
| INVENTORY_RESERVED | PAYMENT_PENDING |
| PAYMENT_PENDING | CONFIRMED, FAILED |
| CONFIRMED, REJECTED, FAILED, CANCELLED | none |

INVENTORY_RESERVED and PAYMENT_PENDING are entered in one transaction, so clients
see the first only in the order's history.

## Normal run

```mermaid
sequenceDiagram
  participant O as Order
  participant I as Inventory
  participant P as Payment
  participant N as Notification
  O->>I: InventoryReservationRequested
  I->>O: InventoryReserved
  O->>P: PaymentRequested
  P->>O: PaymentSucceeded
  P->>N: PaymentSucceeded
  O->>I: InventoryConfirmationRequested
  I->>O: InventoryConfirmed
  O->>N: OrderConfirmed
```

## Compensation

| Failure | Undone by | Result |
|---|---|---|
| Not enough stock | Nothing was done | REJECTED, never charged |
| Payment declined | Release stock | FAILED |
| Payment result unknown | Nothing: ask the provider | Waits |
| Reservation expired before the payment came through | Refund | FAILED, payment REFUNDED |
| Customer cancels while PENDING | Release stock | CANCELLED |

A customer can cancel only while PENDING. After that a charge may be under way,
and stopping it safely would need a refund flow for customers, which v1.0 does not
have.

## Silence

If a step gets no answer, the recovery loop sends the request again after
5 minutes, then 10, up to every hour. Kafka keeps requests safely, so this is only a
safety net: asking sooner would add work to a system that is merely slow. Receivers recognise the order and repeat their
earlier answer without repeating the work.

- **Reserving** is given up after 5 repeats, because releasing is always safe. The
  release also blocks a reservation request that arrives later.
- **Every other step** is repeated for as long as it takes. Giving up would mean
  guessing about money or sold goods. After 2 repeats the order counts in
  `goflow_sagas_stuck`, and an alert fires after 5 minutes.
