# Deployment

## Local

You need Docker with Compose v2 and BuildKit, GNU Make and Go 1.27.5+. Allow about
4 GB of memory.

```bash
make up
```

This creates or completes `.env`, builds the images, creates the topics and waits
until everything is healthy. The first build takes a few minutes. Open ports, all
on 127.0.0.1: 8080 gateway, 3000 Grafana, 9090 Prometheus, 16686 Jaeger, and for
tests 27017 MongoDB, 6379 Redis, 29092 Kafka.

`make down` stops everything and keeps the data. To delete the data too:

```bash
docker compose down -v
```

**A service outside Docker,** for debugging: stop its container, then start it with
its variables from `docker-compose.yml`, using `localhost` addresses and
`directConnection=true` for MongoDB. Without `APP_ENV=production` addresses default
to local ones.

**Docker Hub or the Go proxy blocked or rate limited?** Point the build elsewhere:

```bash
GO_IMAGE=mirror.gcr.io/library/golang:1.27.5-alpine GOPROXY=https://goproxy.example make up
```

## Configuration

Each service checks its settings at startup and lists every problem. With
`APP_ENV=production` nothing falls back to a development address.

| Variable | Service | Default |
|---|---|---|
| `APP_ENV` | all | `development` |
| `HTTP_ADDR`, `METRICS_ADDR` | all | local ports 8080–8084 and 9180–9184; required in production |
| `LOG_LEVEL` | all | `info` |
| `SHUTDOWN_TIMEOUT` | all | `15s` |
| `MONGO_URI` | all | required |
| `REDIS_ADDR`, `REDIS_PASSWORD` | gateway, order, inventory | `localhost:6379`, required |
| `KAFKA_BROKERS` | all but gateway | `localhost:29092` |
| `AUTH_PUBLIC_KEYS` | all but gateway | required; `issuer=key,issuer=key` |
| `AUTH_PRIVATE_KEY` | gateway | required; base64 Ed25519 seed |
| `SERVICE_PRIVATE_KEY` | order | required; base64 Ed25519 seed |
| `ACCESS_TOKEN_TTL` | gateway | `15m` |
| `ADMIN_EMAIL`, `ADMIN_PASSWORD` | gateway | unset; creates this administrator if missing; never changes an existing password |
| `ORDER_URL`, `INVENTORY_URL`, `PAYMENT_URL`, `NOTIFICATION_URL` | gateway; order needs `INVENTORY_URL` | local; required in production |
| `UPSTREAM_TIMEOUT` | gateway | `10s` |
| `CORS_ALLOWED_ORIGINS` | gateway | none |
| `TRUSTED_PROXIES` | gateway | none; networks of your load balancers, such as `10.0.0.0/8` |
| `RATE_LIMIT_AUTH_PER_MINUTE`, `…_READ_…`, `…_WRITE_…` | gateway | 20, 600, 120 |
| `SAGA_STEP_TIMEOUT` | order | `5m`; keep it above the longest queue you expect |
| `RESERVATION_TTL` | inventory | `15m`; keep it above the time a payment normally takes |
| `PAYMENT_SCENARIO` | payment | `by-amount`; or `success`, `decline`, `unavailable`, `timeout`, `ambiguous` |
| `PAYMENT_PROVIDER_TIMEOUT` | payment | `2s` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | all | unset: no export |

## Several instances

All services can run several instances:

```bash
docker compose up -d --no-build --scale order=2 --scale inventory=2 --scale payment=2 --scale notification=2
```

Kafka shares the 6 partitions among them. The gateway can be scaled too, once a load
balancer takes over its port.

## Images

```bash
GOFLOW_VERSION=1.0.0 docker compose build
```

builds `goflow/<service>:1.0.0`. CI builds images but publishes none. To publish,
tag them for your registry and push:

```bash
docker tag goflow/order:1.0.0 registry.example/goflow/order:1.0.0
```

## Towards production

Compose is for development and tests. Before real use: a MongoDB replica set of
three, a Kafka cluster of three with replication factor 3 and `min.insync.replicas=2`,
TLS and authentication everywhere, a secret manager, backups, a load balancer with
TLS and an Alertmanager. [SECURITY.md](SECURITY.md) lists the security gaps. Keep
`transactionLifetimeLimitSeconds=15` on MongoDB; see
[FAILURE_RECOVERY.md](FAILURE_RECOVERY.md#orphaned-transactions).

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| MongoDB authentication fails | `.env` changed after the volume was created. Restore it, or delete the data |
| `run make up` in an error | `.env` is missing or incomplete; `make .env` completes it |
| 429 during manual tests | Raise `RATE_LIMIT_…` in `.env`, then `make up` |
| 503 when signing in | Redis is down; sign-in is refused on purpose |
| Orders stay PENDING | Look at Consumer lag and Outbox backlog on the Kafka dashboard |
