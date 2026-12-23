// Package api exposes the notification history over HTTP.
package api

import (
	"net/http"

	"goflow/pkg/auth"
	"goflow/pkg/httpx"
	"goflow/services/notification/internal/domain"
	"goflow/services/notification/internal/store"
)

// Register adds the routes to mux.
func Register(mux *http.ServeMux, v *auth.Verifier, s *store.Store) {
	list := func(w http.ResponseWriter, r *http.Request) error {
		limit, cursor, err := httpx.PageParams(r)
		if err != nil {
			return err
		}
		p := auth.From(r.Context())
		customer := p.ID
		if p.Role == auth.Admin {
			customer = r.URL.Query().Get("customerId")
		}
		items, err := s.List(r.Context(), customer, cursor, limit+1)
		if err != nil {
			return err
		}
		return httpx.WriteJSON(w, http.StatusOK, httpx.NewPage(items, limit, func(n domain.Notification) string { return n.ID }))
	}
	mux.Handle("GET /api/v1/notifications", v.Require(httpx.Handler(list), auth.Customer, auth.Admin))
}
