package proxy

import (
	"net/http"

	"goflow/pkg/auth"
	"goflow/services/gateway/internal/ratelimit"
)

// Limits are requests per minute and client.
type Limits struct{ Auth, Read, Write int }

// Upstreams are the services behind the gateway.
type Upstreams struct{ Orders, Inventory, Payments, Notifications http.Handler }

// Routes registers every public route. Anything not listed is a 404 here, so
// internal endpoints cannot be reached by accident. The gateway checks tokens
// and roles first; the services check again and decide about ownership.
func Routes(mux *http.ServeMux, v *auth.Verifier, l *ratelimit.Limiter, limits Limits, up Upstreams) {
	read := ratelimit.Policy{Category: "read", PerMinute: limits.Read}
	write := ratelimit.Policy{Category: "write", PerMinute: limits.Write}
	user := []auth.Role{auth.Customer, auth.Admin}
	admin := []auth.Role{auth.Admin}
	for _, r := range []struct {
		pattern string
		policy  ratelimit.Policy
		roles   []auth.Role // nil means public
		to      http.Handler
	}{
		{"POST /api/v1/orders", write, user, up.Orders},
		{"GET /api/v1/orders", read, user, up.Orders},
		{"GET /api/v1/orders/{id}", read, user, up.Orders},
		{"POST /api/v1/orders/{id}/cancel", write, user, up.Orders},

		{"GET /api/v1/inventory/products", read, nil, up.Inventory},
		{"GET /api/v1/inventory/products/{id}", read, nil, up.Inventory},
		{"GET /api/v1/inventory/{productID}", read, nil, up.Inventory},
		{"POST /api/v1/inventory/products", write, admin, up.Inventory},
		{"PUT /api/v1/inventory/products/{id}", write, admin, up.Inventory},
		{"POST /api/v1/inventory/{productID}/adjustments", write, admin, up.Inventory},
		{"POST /api/v1/inventory/reservations", write, admin, up.Inventory},
		{"GET /api/v1/inventory/reservations/{id}", read, admin, up.Inventory},
		{"POST /api/v1/inventory/reservations/{id}/release", write, admin, up.Inventory},
		{"POST /api/v1/inventory/reservations/{id}/confirm", write, admin, up.Inventory},

		{"POST /api/v1/payments", write, admin, up.Payments},
		{"GET /api/v1/payments/{id}", read, user, up.Payments},
		{"GET /api/v1/payments/order/{orderID}", read, user, up.Payments},

		{"GET /api/v1/notifications", read, user, up.Notifications},
	} {
		h := r.to
		if r.roles != nil {
			h = v.Require(h, r.roles...)
		}
		mux.Handle(r.pattern, l.Limit(r.policy, h))
	}
}
