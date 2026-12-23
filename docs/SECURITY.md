# Security

## Who may do what

Customers sign in at the gateway with a password (bcrypt, cost 10) and get an
access token (15 minutes) and a refresh token (14 days). Refresh tokens are stored
as hashes and work once. If one is used twice it was copied, so the whole session
ends.

**Tokens are signed with Ed25519, one key per issuer.** Verifiers hold only public
keys.

| Issuer | May issue |
|---|---|
| gateway | CUSTOMER and ADMIN tokens |
| any other service | SERVICE tokens naming itself |

A compromised order service therefore cannot pose as a customer or administrator.
Every service verifies tokens itself instead of trusting the gateway's word. The
gateway checks roles, the owning service checks ownership. Data of others looks
like missing data: 404.

`/internal/…` endpoints need a SERVICE token and are not routed by the gateway.

## Controls

| Control | Where |
|---|---|
| Only listed routes are forwarded | `services/gateway/internal/proxy/routes.go` |
| Rate limits; sign-in limited by address. Behind a load balancer, set `TRUSTED_PROXIES` to its network, or all clients share one address | gateway |
| 1 MiB body limit, unknown JSON fields refused, timeouts | every service |
| Security headers; CORS closed unless `CORS_ALLOWED_ORIGINS` is set | gateway |
| Internal errors are logged, not shown | `pkg/httpx` |
| Log fields that look sensitive are redacted | `pkg/logger` |
| One database login per service | `deployments/mongo/create-users.js` |
| Containers: no shell, no root, read-only, no capabilities | Dockerfile, Compose |
| Known vulnerabilities in dependencies | `make vulncheck`, also weekly in CI |

GoFlow never handles card data. Payments are simulated.

## Secrets

`make up` generates all secrets into `.env`, readable by its owner only and
ignored by Git. Services read them from the environment and refuse to start
without them.

**To rotate a signing key,** replace the private and public key in `.env` and run
`make up`. Access tokens signed with the old key stop working at once; clients get
new ones with their refresh token.

## What is missing for production

- **TLS.** The gateway speaks plain HTTP and expects a load balancer in front.
  Traffic between services, MongoDB, Redis and Kafka is not encrypted.
- **Kafka has no authentication.** Anyone on its network can publish any event,
  including PaymentSucceeded. This is the most important gap to close.
- **Secrets** should come from a secret manager instead of a file.
- **Accounts** have no email verification, password reset or second factor, and
  registration reveals whether an address has an account.
- Signing out does not end access tokens already issued (15 minutes at most).
