# Database design

MongoDB 9.0 as a replica set, because transactions need one. All writes use
majority write concern. One database and one login per service.

| Collection | Key | Indexes | Serves |
|---|---|---|---|
| **gateway** `users` | UUID | `email` unique | sign-in |
| `sessions` | SHA-256 of the refresh token | `family`; `expiresAt` TTL | refresh, theft detection |
| **order** `orders` | UUIDv7 | `customerId, _id desc` | a customer's orders, newest first |
| `sagas` | UUID | `orderId` unique; `nextCheckAt` sparse | recovery |
| `idempotency_keys` | `customer:key` | `createdAt` TTL 24 h | duplicate requests |
| **inventory** `products` | UUIDv7 | `sku` unique; `active, _id desc` | catalogue |
| `stock` | product ID | none | reservations |
| `reservations` | UUID | `orderId` unique; `expiresAt` where RESERVED | expiry |
| `adjustments` | `product:key` | `at` TTL 7 days | duplicate restocking |
| **payment** `payments` | UUID | `orderId`, `idempotencyKey` unique; `nextAttemptAt` sparse | settlement |
| `simulated_provider` | payment ID | none | the simulator's own books; the service never reads them |
| **notification** `notifications` | UUIDv7 | `orderId, templateId, channel` unique; `customerId, _id desc`; `nextAttemptAt` sparse | delivery, history |
| `recipients` | order ID | none | whom to notify |
| `recorded_emails` | notification ID | none | the development email provider |
| **four services** `outbox` | event ID (UUIDv7) | `_id, pending` where pending; `publishedAt` TTL 7 days | publishing |
| `inbox` | event ID | `processedAt` TTL 30 days | duplicate events |
| `leases` | name | none | choosing the publisher |

**UUIDv7** starts with the time, so sorting by `_id` sorts by creation and pages
stay stable while new documents arrive.

**Money** is a 64-bit integer in minor units. The largest allowed order, 100 items
of 10,000 units at 10^11, is 10^17 and fits.

**Queues** (`nextAttemptAt`, `nextCheckAt`) exist as a field only while there is
work, so their indexes stay small however large the history grows.

**Indexes and collections** are created by each service at startup. Changing an
existing index needs a manual migration.

**Personal data:** names and emails in `users`; emails also in `orders`,
`recipients`, `notifications` and in OrderCreated events. There is no automatic
deletion of a customer's data yet.
