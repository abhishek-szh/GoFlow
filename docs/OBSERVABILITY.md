# Observability

| What | Where |
|---|---|
| Dashboards | Grafana, http://localhost:3000, folder GoFlow. User `admin`, password in `.env` |
| Metrics and alerts | Prometheus, http://localhost:9090 |
| Traces | Jaeger, http://localhost:16686 |
| Logs | `make logs` |

## Following one order

1. Take `requestId` from the response, or `X-Request-ID`.
2. `docker compose logs | grep <id>` finds it in all services: as `request_id` for
   the HTTP request and as `correlation_id` for all events that followed.
3. Log lines carry `trace_id`. Open it in Jaeger to see the whole workflow, from
   the HTTP request through Kafka to the notification, with every database command.

Traces survive waiting: the outbox and work queues store the trace context with
the work. Jaeger keeps traces in memory only.

## Metrics

Each service serves `/metrics` on its own port, which the gateway does not expose.

| Metric | Labels |
|---|---|
| `goflow_http_requests_total`, `goflow_http_request_duration_seconds` | route, status |
| `goflow_orders_total` | status |
| `goflow_reservations_total` | status |
| `goflow_payments_total` | status |
| `goflow_payment_attempts_unclear_total`, `goflow_payments_unsettled` | |
| `goflow_notifications_total` | channel, status |
| `goflow_sagas_stuck`, `goflow_saga_retries_total` | step |
| `goflow_events_published_total`, `goflow_events_consumed_total` | type, result |
| `goflow_event_retries_total` | type |
| `goflow_kafka_consumer_lag` | topic |
| `goflow_outbox_pending` | |
| `goflow_cache_requests_total` | cache, result |
| `goflow_rate_limit_total` | category, result |

No label holds an ID, so the number of series stays small. Gauges that count
database records, such as `goflow_outbox_pending`, are reported by every instance:
use `max`, not `sum`, when a service has several.

## Health

| Endpoint | Fails when | Use it to |
|---|---|---|
| `/health/live` | the process cannot answer | restart |
| `/health/ready` | a required dependency is down | stop sending traffic |

Only MongoDB is required, and not for the gateway. Without Kafka, events wait in
the outbox; without Redis, reads are slower. Both show as `degraded` with status
200, so an outage there does not restart healthy services.

## Alerts

Defined in `deployments/monitoring/alerts.yml`: service down, dead letters, outbox
backlog, consumer lag, stuck sagas, unsettled payments, error rate above 5%.
Prometheus shows them; sending them needs an Alertmanager.
[FAILURE_RECOVERY.md](FAILURE_RECOVERY.md) says what to do for each.
