// Package api exposes the order service over HTTP.
package api

import (
	"errors"
	"net/http"
	"regexp"

	"goflow/pkg/auth"
	"goflow/pkg/httpx"
	"goflow/services/order/internal/app"
	"goflow/services/order/internal/domain"
)

var validKey = regexp.MustCompile(`^[\x21-\x7e]{1,128}$`)

type handler struct{ orders *app.Service }

// Register adds the routes to mux.
func Register(mux *http.ServeMux, verifier *auth.Verifier, orders *app.Service) {
	h := handler{orders}
	route := func(pattern string, f httpx.Handler) {
		mux.Handle(pattern, verifier.Require(f, auth.Customer, auth.Admin))
	}
	route("POST /api/v1/orders", h.create)
	route("GET /api/v1/orders", h.list)
	route("GET /api/v1/orders/{id}", h.get)
	route("POST /api/v1/orders/{id}/cancel", h.cancel)
}

func translate(err error) error {
	switch {
	case errors.Is(err, domain.ErrInvalid):
		return httpx.NewError(http.StatusUnprocessableEntity, "INVALID_ORDER", err.Error())
	case errors.Is(err, app.ErrNotFound):
		return httpx.NotFound("order")
	case errors.Is(err, app.ErrKeyReused):
		return httpx.NewError(http.StatusConflict, "IDEMPOTENCY_KEY_REUSED", err.Error())
	case errors.Is(err, domain.ErrNotCancellable):
		return httpx.NewError(http.StatusConflict, "NOT_CANCELLABLE", err.Error())
	case errors.Is(err, app.ErrCatalogUnavailable):
		return httpx.NewError(http.StatusServiceUnavailable, "UNAVAILABLE", "products cannot be checked right now; try again")
	}
	return err
}

func (h handler) create(w http.ResponseWriter, r *http.Request) error {
	body, err := httpx.Decode[struct {
		Items []domain.Line `json:"items"`
	}](r)
	if err != nil {
		return err
	}
	key := r.Header.Get("Idempotency-Key")
	if !validKey.MatchString(key) {
		return httpx.Invalid("the Idempotency-Key header is required: 1 to 128 printable characters without spaces")
	}
	p := auth.From(r.Context())
	o, created, err := h.orders.Create(r.Context(), app.CreateCommand{CustomerID: p.ID, CustomerEmail: p.Email,
		IdempotencyKey: key, CorrelationID: r.Header.Get(httpx.RequestIDHeader), Lines: body.Items})
	if err != nil {
		return translate(err)
	}
	w.Header().Set("Location", "/api/v1/orders/"+o.ID)
	if !created {
		w.Header().Set("Idempotency-Replayed", "true")
		return httpx.WriteJSON(w, http.StatusOK, o)
	}
	return httpx.WriteJSON(w, http.StatusCreated, o)
}

// find hides other customers' orders behind the same 404 as missing ones.
func (h handler) find(r *http.Request) (domain.Order, error) {
	o, err := h.orders.Get(r.Context(), r.PathValue("id"))
	if err == nil && !auth.From(r.Context()).CanAccess(o.CustomerID) {
		err = app.ErrNotFound
	}
	return o, translate(err)
}

func (h handler) get(w http.ResponseWriter, r *http.Request) error {
	o, err := h.find(r)
	if err != nil {
		return err
	}
	return httpx.WriteJSON(w, http.StatusOK, o)
}

func (h handler) cancel(w http.ResponseWriter, r *http.Request) error {
	o, err := h.find(r)
	if err != nil {
		return err
	}
	o, err = h.orders.Cancel(r.Context(), o.ID, r.Header.Get(httpx.RequestIDHeader))
	if err != nil {
		return translate(err)
	}
	return httpx.WriteJSON(w, http.StatusOK, o)
}

func (h handler) list(w http.ResponseWriter, r *http.Request) error {
	limit, cursor, err := httpx.PageParams(r)
	if err != nil {
		return err
	}
	p := auth.From(r.Context())
	customer := p.ID
	if p.Role == auth.Admin {
		customer = r.URL.Query().Get("customerId")
	}
	items, err := h.orders.List(r.Context(), app.ListFilter{CustomerID: customer, Before: cursor, Limit: limit + 1})
	if err != nil {
		return err
	}
	return httpx.WriteJSON(w, http.StatusOK, httpx.NewPage(items, limit, func(o domain.Order) string { return o.ID }))
}
