// Package api exposes the payment service over HTTP and Kafka.
package api

import (
	"context"
	"errors"
	"net/http"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/contracts/events"
	"goflow/pkg/auth"
	"goflow/pkg/httpx"
	"goflow/pkg/messaging"
	"goflow/services/payment/internal/domain"
	"goflow/services/payment/internal/store"
)

type handler struct{ store *store.Store }

// Register adds the routes to mux.
func Register(mux *http.ServeMux, v *auth.Verifier, s *store.Store) {
	h := handler{s}
	mux.Handle("POST /api/v1/payments", v.Require(httpx.Handler(h.create), auth.Admin, auth.Service))
	mux.Handle("GET /api/v1/payments/{id}", v.Require(h.get(s.ByID, "id"), auth.Customer, auth.Admin, auth.Service))
	mux.Handle("GET /api/v1/payments/order/{orderID}", v.Require(h.get(s.ByOrder, "orderID"), auth.Customer, auth.Admin, auth.Service))
}

// Handlers returns the saga commands this service executes.
func Handlers(s *store.Store) map[string]messaging.Handler {
	return map[string]messaging.Handler{
		events.PaymentRequested: messaging.Handle(func(ctx context.Context, p events.PaymentRequestedPayload) error {
			_, _, err := s.Request(ctx, domain.Request{OrderID: p.OrderID, CustomerID: p.CustomerID, Amount: p.Amount, Currency: p.Currency, IdempotencyKey: "order:" + p.OrderID})
			return classify(err)
		}),
		events.PaymentRefundRequested: messaging.Handle(func(ctx context.Context, p events.OrderReferencePayload) error {
			return classify(s.RequestRefund(ctx, p.OrderID))
		}),
	}
}

// classify marks errors that a retry cannot change.
func classify(err error) error {
	if errors.Is(err, domain.ErrInvalid) || errors.Is(err, domain.ErrConflict) || errors.Is(err, domain.ErrNotFound) {
		return messaging.Permanent(err)
	}
	return err
}

func (h handler) create(w http.ResponseWriter, r *http.Request) error {
	body, err := httpx.Decode[struct {
		OrderID    string `json:"orderId"`
		CustomerID string `json:"customerId"`
		Amount     int64  `json:"amount"`
		Currency   string `json:"currency"`
	}](r)
	if err != nil {
		return err
	}
	p, created, err := h.store.Request(r.Context(), domain.Request{OrderID: body.OrderID, CustomerID: body.CustomerID,
		Amount: body.Amount, Currency: body.Currency, IdempotencyKey: r.Header.Get("Idempotency-Key")})
	switch {
	case errors.Is(err, domain.ErrInvalid):
		return httpx.NewError(http.StatusUnprocessableEntity, "INVALID", err.Error())
	case errors.Is(err, domain.ErrConflict), mongo.IsDuplicateKeyError(err):
		return httpx.NewError(http.StatusConflict, "CONFLICT", "the order or the idempotency key already has a payment")
	case err != nil:
		return err
	case !created:
		return httpx.WriteJSON(w, http.StatusOK, p)
	}
	return httpx.WriteJSON(w, http.StatusAccepted, p) // settled in the background
}

func (h handler) get(find func(context.Context, string) (domain.Payment, error), param string) httpx.Handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		p, err := find(r.Context(), r.PathValue(param))
		if errors.Is(err, domain.ErrNotFound) || (err == nil && !auth.From(r.Context()).CanAccess(p.CustomerID)) {
			return httpx.NotFound("payment")
		}
		if err != nil {
			return err
		}
		return httpx.WriteJSON(w, http.StatusOK, p)
	}
}
