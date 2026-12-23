# Changelog

This project follows [Semantic Versioning](https://semver.org).

## 1.0.0 (2026-12-22)

First release.

- **Orders** with server-side prices, idempotency keys, cancellation and paging.
- **Saga** over inventory and payment with compensation, timeouts and recovery.
- **Inventory** with all-or-nothing reservations, expiry and no overselling.
- **Payments**, simulated, with five failure scenarios, refunds and reconciliation.
- **Notifications** by email (recorded locally, not sent) and in the app.
- **Events** through Kafka with outbox, inbox, retries, dead letters and a replay tool.
- **Accounts** with rotating refresh tokens, roles and per-service signing keys.
- **Operations**: rate limits, caching, metrics, traces, eight dashboards, alerts.

Known limitations are listed in [docs/SECURITY.md](docs/SECURITY.md#what-is-missing-for-production),
[docs/DEPLOYMENT.md](docs/DEPLOYMENT.md#towards-production) and
[docs/TRADEOFFS.md](docs/TRADEOFFS.md#deliberately-left-out).
