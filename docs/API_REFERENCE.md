# API reference

The full contract is [`contracts/openapi/goflow.v1.yaml`](../contracts/openapi/goflow.v1.yaml).
The end-to-end tests check every response against it and fail if an endpoint is
undocumented or untested. Open it in any OpenAPI viewer.

| Method and path | Role |
|---|---|
| `POST /api/v1/auth/register`, `/login`, `/refresh`, `/logout` | anyone |
| `GET /api/v1/inventory/products`, `/products/{id}`, `/{productID}` | anyone |
| `POST /api/v1/orders` | customer |
| `GET /api/v1/orders`, `/orders/{id}` | customer (own), admin |
| `POST /api/v1/orders/{id}/cancel` | customer (own), admin |
| `GET /api/v1/payments/{id}`, `/payments/order/{orderID}` | customer (own), admin |
| `GET /api/v1/notifications` | customer (own), admin |
| `POST /api/v1/inventory/products`, `PUT /products/{id}`, `POST /{productID}/adjustments` | admin |
| `POST /api/v1/inventory/reservations`, `GET …/{id}`, `POST …/{id}/release`, `…/{id}/confirm` | admin |
| `POST /api/v1/payments` | admin |
| `GET /health/live`, `/health/ready` | anyone |

Beyond the brief: accounts, `PUT` for products, stock adjustments, order
cancellation and the notification list. Without them the platform could not be
operated or the CANCELLED state never reached.

## Example

```bash
curl -s localhost:8080/api/v1/auth/register -d '{"email":"ann@example.com","name":"Ann","password":"a long password"}'
```

```bash
TOKEN=$(curl -s localhost:8080/api/v1/auth/login -d '{"email":"ann@example.com","password":"a long password"}' | jq -r .accessToken)
```

```bash
curl -s localhost:8080/api/v1/orders -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: $(uuidgen)" -d '{"items":[{"productId":"<id>","quantity":1}]}'
```

To try failures, give a product a price with one of these endings and order one
unit: `01` is declined, `02` succeeds after two refusals, `03` times out after
charging, `04` charges but reports an error.

## Errors

```json
{"error": {"code": "NOT_FOUND", "message": "order not found", "requestId": "5f1c…"}}
```

| Status | Repeat the request? |
|---|---|
| 400, 401, 403, 404, 409, 422 | Not without changing it |
| 429, 503 | Yes, after `Retry-After` if given |
| 500, 502, 504 | Yes, with the same `Idempotency-Key` |
