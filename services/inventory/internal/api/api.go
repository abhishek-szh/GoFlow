// Package api exposes the inventory service over HTTP and Kafka.
package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/contracts/events"
	"goflow/pkg/auth"
	"goflow/pkg/httpx"
	"goflow/pkg/messaging"
	"goflow/services/inventory/internal/domain"
	"goflow/services/inventory/internal/store"
)

type handler struct{ store *store.Store }

// Register adds the routes to mux. Reading the catalogue is public.
func Register(mux *http.ServeMux, v *auth.Verifier, s *store.Store) {
	h := handler{s}
	mux.Handle("GET /api/v1/inventory/products", httpx.Handler(h.listProducts))
	mux.Handle("GET /api/v1/inventory/products/{id}", httpx.Handler(h.getProduct))
	mux.Handle("GET /api/v1/inventory/{productID}", httpx.Handler(h.getStock))
	admin := func(pattern string, f httpx.Handler) { mux.Handle(pattern, v.Require(f, auth.Admin)) }
	admin("POST /api/v1/inventory/products", h.createProduct)
	admin("PUT /api/v1/inventory/products/{id}", h.updateProduct)
	admin("POST /api/v1/inventory/{productID}/adjustments", h.adjust)
	internal := func(pattern string, f httpx.Handler) { mux.Handle(pattern, v.Require(f, auth.Admin, auth.Service)) }
	internal("POST /api/v1/inventory/reservations", h.reserve)
	internal("GET /api/v1/inventory/reservations/{id}", h.getReservation)
	internal("POST /api/v1/inventory/reservations/{id}/release", h.release)
	internal("POST /api/v1/inventory/reservations/{id}/confirm", h.confirm)
	mux.Handle("GET /internal/v1/prices", v.Require(httpx.Handler(h.prices), auth.Service)) // not routed by the gateway
}

// Handlers returns the saga commands this service executes.
func Handlers(s *store.Store) map[string]messaging.Handler {
	return map[string]messaging.Handler{
		events.InventoryReservationRequested: messaging.Handle(func(ctx context.Context, p events.ReservationRequestedPayload) error {
			items := make([]domain.Item, len(p.Items))
			for i, it := range p.Items {
				items[i] = domain.Item{ProductID: it.ProductID, Quantity: it.Quantity}
			}
			_, err := s.Reserve(ctx, p.OrderID, items)
			return classify(err)
		}),
		events.InventoryConfirmationRequested: messaging.Handle(func(ctx context.Context, p events.OrderReferencePayload) error {
			_, err := s.Confirm(ctx, p.OrderID)
			return classify(err)
		}),
		events.InventoryReleaseRequested: messaging.Handle(func(ctx context.Context, p events.OrderReferencePayload) error {
			_, err := s.Release(ctx, p.OrderID, p.Reason)
			return classify(err)
		}),
	}
}

// classify marks errors that a retry cannot change.
func classify(err error) error {
	if errors.Is(err, domain.ErrInvalid) || errors.Is(err, domain.ErrConflict) {
		return messaging.Permanent(err)
	}
	return err
}

func translate(err error) error {
	switch {
	case errors.Is(err, domain.ErrInvalid):
		return httpx.NewError(http.StatusUnprocessableEntity, "INVALID", err.Error())
	case errors.Is(err, domain.ErrNotFound):
		return httpx.NotFound("resource")
	case errors.Is(err, domain.ErrConflict):
		return httpx.NewError(http.StatusConflict, "CONFLICT", err.Error())
	case mongo.IsDuplicateKeyError(err): // two first requests for one order at once
		return httpx.NewError(http.StatusConflict, "CONFLICT", "a concurrent request was faster; repeat the request")
	}
	return err
}

func reply[T any](w http.ResponseWriter, status int, v T, err error) error {
	if err != nil {
		return translate(err)
	}
	return httpx.WriteJSON(w, status, v)
}

type productBody struct {
	Name            string `json:"name"`
	Description     string `json:"description"`
	SKU             string `json:"sku"`
	Price           int64  `json:"price"`
	Currency        string `json:"currency"`
	Active          *bool  `json:"active"`
	InitialQuantity int64  `json:"initialQuantity"`
}

func (b productBody) product(id string) domain.Product {
	return domain.Product{ID: id, Name: b.Name, Description: b.Description, SKU: b.SKU, Price: b.Price, Currency: b.Currency, Active: b.Active == nil || *b.Active}
}

func (h handler) createProduct(w http.ResponseWriter, r *http.Request) error {
	body, err := httpx.Decode[productBody](r)
	if err != nil {
		return err
	}
	p, err := h.store.CreateProduct(r.Context(), body.product(""), body.InitialQuantity)
	return reply(w, http.StatusCreated, p, err)
}

func (h handler) updateProduct(w http.ResponseWriter, r *http.Request) error {
	body, err := httpx.Decode[productBody](r)
	if err != nil {
		return err
	}
	if body.InitialQuantity != 0 {
		return httpx.Invalid("use adjustments to change stock")
	}
	p, err := h.store.UpdateProduct(r.Context(), body.product(r.PathValue("id")))
	return reply(w, http.StatusOK, p, err)
}

func (h handler) getProduct(w http.ResponseWriter, r *http.Request) error {
	p, err := h.store.Product(r.Context(), r.PathValue("id"))
	return reply(w, http.StatusOK, p, err)
}

func (h handler) listProducts(w http.ResponseWriter, r *http.Request) error {
	limit, cursor, err := httpx.PageParams(r)
	if err != nil {
		return err
	}
	items, err := h.store.Products(r.Context(), cursor, limit+1)
	return reply(w, http.StatusOK, httpx.NewPage(items, limit, func(p domain.Product) string { return p.ID }), err)
}

func (h handler) getStock(w http.ResponseWriter, r *http.Request) error {
	s, err := h.store.Stock(r.Context(), r.PathValue("productID"))
	return reply(w, http.StatusOK, s, err)
}

func (h handler) adjust(w http.ResponseWriter, r *http.Request) error {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 128 {
		return httpx.Invalid("the Idempotency-Key header is required")
	}
	body, err := httpx.Decode[struct {
		Delta int64 `json:"delta"`
	}](r)
	if err != nil {
		return err
	}
	s, err := h.store.Adjust(r.Context(), r.PathValue("productID"), key, body.Delta)
	return reply(w, http.StatusOK, s, err)
}

func (h handler) reserve(w http.ResponseWriter, r *http.Request) error {
	body, err := httpx.Decode[struct {
		OrderID string        `json:"orderId"`
		Items   []domain.Item `json:"items"`
	}](r)
	if err != nil {
		return err
	}
	res, err := h.store.Reserve(r.Context(), body.OrderID, body.Items)
	if err == nil && res.Status == domain.Rejected {
		return httpx.NewError(http.StatusConflict, "INSUFFICIENT_STOCK", res.Reason)
	}
	return reply(w, http.StatusCreated, res, err)
}

func (h handler) getReservation(w http.ResponseWriter, r *http.Request) error {
	res, err := h.store.Reservation(r.Context(), r.PathValue("id"))
	return reply(w, http.StatusOK, res, err)
}

func (h handler) release(w http.ResponseWriter, r *http.Request) error {
	res, err := h.store.Reservation(r.Context(), r.PathValue("id"))
	if err == nil {
		res, err = h.store.Release(r.Context(), res.OrderID, "released through the API")
	}
	return reply(w, http.StatusOK, res, err)
}

func (h handler) confirm(w http.ResponseWriter, r *http.Request) error {
	res, err := h.store.Reservation(r.Context(), r.PathValue("id"))
	if err == nil {
		res, err = h.store.Confirm(r.Context(), res.OrderID)
	}
	if err == nil && res.Status != domain.Confirmed {
		return httpx.NewError(http.StatusConflict, "NOT_CONFIRMABLE", "the reservation is "+strings.ToLower(string(res.Status)))
	}
	return reply(w, http.StatusOK, res, err)
}

func (h handler) prices(w http.ResponseWriter, r *http.Request) error {
	ids := strings.Split(r.URL.Query().Get("ids"), ",")
	if len(ids) > 100 {
		return httpx.Invalid("at most 100 products")
	}
	products, err := h.store.ActiveProducts(r.Context(), ids)
	type price struct {
		ProductID string `json:"productId"`
		Price     int64  `json:"price"`
		Currency  string `json:"currency"`
	}
	prices := make([]price, len(products))
	for i, p := range products {
		prices[i] = price{p.ID, p.Price, p.Currency}
	}
	return reply(w, http.StatusOK, map[string]any{"prices": prices}, err)
}
