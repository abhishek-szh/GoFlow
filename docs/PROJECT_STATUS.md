# Project status

| | |
|---|---|
| Version | 1.0.0, prepared but not published |
| Phases | 0 to 9 built |
| Acceptance | **CONDITIONAL PASS**: everything passes locally, CI has not run on GitHub yet |

The brief is in [SPECIFICATION.md](SPECIFICATION.md). Test evidence is in
[TESTING.md](TESTING.md).

**How it was built.** After Phase 0, the shared parts of later phases (tokens,
tracing, metrics, outbox) were designed in from the start instead of being added to
finished services. The phases were therefore completed together, not one after
another with a report each. The table below checks each phase's criteria against
the finished platform.

## Acceptance by phase (2026-12-22)

| Phase | Status | Evidence |
|---|---|---|
| 0 Foundation | CONDITIONAL PASS | Only CI on GitHub is open. `actionlint` passes and every `make` command CI uses passes from a freshly unpacked copy |
| 1 Gateway and orders | PASS | Order API tests with 30 simultaneous duplicates, gateway routing, paging, shutdown |
| 2 Inventory | PASS | 10 units never yield more than 10 reservations; expiry; races of confirm and release |
| 3 Events | PASS | Outbox through outage and restart, duplicates, retries, dead letters, replay |
| 4 Payment and saga | PASS | Five payment scenarios, compensation, refund, restart, lost answer |
| 5 Notifications | PASS | All six triggers, duplicates, failing provider, invalid address, crash |
| 6 Redis | PASS | Hits, misses, stale readers, outage; limits shared by two gateways; reads twice as fast |
| 7 Security and operations | PASS | Access rules per route, tokens, one trace across five services, metrics, dashboards |
| 8 Verification | PASS | 12 fault scenarios, six load profiles, 17,438 orders checked |
| 9 Release | CONDITIONAL PASS | Documents, changelog, license and tag exist. CI on GitHub is open |

## Open

1. **CI on GitHub: NOT TESTED.** There is no GitHub repository yet.
2. Module paths are `goflow/…`. Rename them to the repository's address if anyone is
   to import them.

## Review

| Area | Grade | Reason |
|---|---|---|
| Architecture, service isolation | Good | One synchronous dependency; database access is enforced and tested |
| Go code | Good | Lint, vet and race detector are clean |
| Database design | Good | Every query of the hot paths has an index. No migration tool |
| API design | Good | Every response is checked against the OpenAPI document |
| Kafka and event consistency | Good | Every crash point has a test. Kafka itself is unauthenticated |
| Inventory | Very good | Correct under races, faults and load, to the unit |
| Saga | Very good | Exhaustive test of answer sequences; recovers from lost answers |
| Payments | Very good | Never guesses about an unknown result. Simulated only |
| Notifications | Good | Duplicates excluded by a constraint. No email is sent |
| Security | Fair | Sound tokens and access rules. No TLS, no Kafka authentication, no account recovery |
| Observability | Good | Logs, metrics and traces share IDs. Alerts are not sent anywhere |
| Performance | Fair | About 35 to 40 completed orders/s with everything on one 4-core machine |
| Tests | Good | Faults on real containers. No packet loss, no cluster failover |
| Deployment | Fair | Reproducible with one command, for one machine only |
| Documentation | Good | Limits are stated where they apply |

**Found and fixed during the review:** partitions processed one after another under
backlog; retries blocked for a minute by orphaned transactions; full scans for two
metrics; client disconnects counted as server errors; a vulnerable version of
`golang.org/x/net` (GO-2026-7051). A second review fixed events overtaking a failed one,
needless repeat requests under load, payment messages given up while the address was
not known yet, one shared sign-in limit behind a load balancer, and an administrator
that could silently be missing.

**Most important next steps:** authenticate and encrypt Kafka; TLS between services;
a real email provider with address
verification; deletion of a customer's data.

## For whoever continues

- Read [ARCHITECTURE.md](ARCHITECTURE.md), then [SYSTEM_DESIGN.md](SYSTEM_DESIGN.md).
- Rules in `internal/domain` have no I/O. Keep it that way; it is what makes the
  exhaustive saga test possible.
- An event handler must do all its work through the context it is given. That is the
  transaction which also records the event as processed.
- A new event type needs an entry in `contracts/events`, the JSON schema and the
  sample list in the contract test, which fails otherwise.
- A new route needs an entry in the gateway's `routes.go`, its access test and the
  OpenAPI document. The tests fail if one is missing.
- `make infra` is enough for integration tests. After changing a service, `make up`
  rebuilds it for the end to end tests.
