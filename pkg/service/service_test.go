package service

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRouting(t *testing.T) {
	a := &App{Mux: http.NewServeMux()}
	a.Mux.HandleFunc("GET /x", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	for _, tt := range []struct {
		method, path string
		status       int
		code         string
	}{{"GET", "/x", 418, ""}, {"GET", "/y", 404, "NOT_FOUND"}, {"POST", "/x", 405, "METHOD_NOT_ALLOWED"}} {
		w := httptest.NewRecorder()
		a.route(w, httptest.NewRequest(tt.method, tt.path, nil))
		var body struct{ Error struct{ Code string } }
		_ = json.Unmarshal(w.Body.Bytes(), &body)
		if w.Code != tt.status || body.Error.Code != tt.code {
			t.Errorf("%s %s: %d %s", tt.method, tt.path, w.Code, w.Body)
		}
	}
}

func TestReadiness(t *testing.T) {
	up := func(context.Context) error { return nil }
	down := func(context.Context) error { return errors.New("down") }
	for name, tt := range map[string]struct {
		required, optional func(context.Context) error
		code               int
		status             string
	}{
		"all up": {up, up, 200, "ok"}, "optional down": {up, down, 200, "degraded"},
		"required down": {down, up, 503, "unavailable"}, "both down": {down, down, 503, "unavailable"},
	} {
		a := &App{Log: slog.New(slog.DiscardHandler)}
		a.Check("required", true, tt.required)
		a.Check("optional", false, tt.optional)
		w := httptest.NewRecorder()
		_ = a.ready(w, httptest.NewRequest("GET", "/", nil))
		var body struct{ Status string }
		_ = json.Unmarshal(w.Body.Bytes(), &body)
		if w.Code != tt.code || body.Status != tt.status {
			t.Errorf("%s: %d %s", name, w.Code, w.Body)
		}
	}
}
