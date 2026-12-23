package httpx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type body struct {
	Name string `json:"name"`
}

func serve(t *testing.T, h Handler, payload, requestID string) (*httptest.ResponseRecorder, string) {
	t.Helper()
	var logs bytes.Buffer
	r := httptest.NewRequest("POST", "/x", strings.NewReader(payload))
	r.Header.Set(RequestIDHeader, requestID)
	w := httptest.NewRecorder()
	Middleware(slog.New(slog.NewJSONHandler(&logs, nil)), h).ServeHTTP(w, r)
	return w, logs.String()
}

func TestErrorsAreNormalised(t *testing.T) {
	decode := func(_ http.ResponseWriter, r *http.Request) error { _, err := Decode[body](r); return err }
	tests := map[string]struct {
		h       Handler
		payload string
		status  int
		code    string
	}{
		"client error":   {func(http.ResponseWriter, *http.Request) error { return NotFound("order") }, "", 404, "NOT_FOUND"},
		"internal error": {func(http.ResponseWriter, *http.Request) error { return errors.New("db password leaked") }, "", 500, "INTERNAL"},
		"client left":    {func(http.ResponseWriter, *http.Request) error { return fmt.Errorf("find: %w", context.Canceled) }, "", 499, "CLIENT_CLOSED"},
		"panic":          {func(http.ResponseWriter, *http.Request) error { panic("boom") }, "", 500, "INTERNAL"},
		"bad json":       {decode, "{", 400, "INVALID_REQUEST"},
		"unknown field":  {decode, `{"nme":"x"}`, 400, "INVALID_REQUEST"},
		"trailing data":  {decode, `{} {}`, 400, "INVALID_REQUEST"},
		"empty body":     {decode, "", 400, "INVALID_REQUEST"},
		"too large":      {decode, `{"name":"` + strings.Repeat("x", maxBody) + `"}`, 413, "TOO_LARGE"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w, logs := serve(t, tt.h, tt.payload, "req-1")
			var got struct {
				Error struct{ Code, Message, RequestID string }
			}
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if w.Code != tt.status || got.Error.Code != tt.code || got.Error.RequestID != "req-1" {
				t.Errorf("got %d %+v", w.Code, got)
			}
			if strings.Contains(w.Body.String(), "leaked") {
				t.Error("internal details reached the client")
			}
			if !strings.Contains(logs, `"http request"`) {
				t.Error("no access log entry")
			}
		})
	}
}

func TestRequestID(t *testing.T) {
	ok := func(http.ResponseWriter, *http.Request) error { return nil }
	if w, _ := serve(t, ok, "", "abc-1"); w.Header().Get(RequestIDHeader) != "abc-1" {
		t.Error("a valid request ID was replaced")
	}
	if w, _ := serve(t, ok, "", "bad\nid"); w.Header().Get(RequestIDHeader) == "bad\nid" || w.Header().Get(RequestIDHeader) == "" {
		t.Error("an invalid request ID was kept")
	}
}

func TestPaging(t *testing.T) {
	id := func(s string) string { return s }
	if p := NewPage([]string{"c", "b", "a"}, 2, id); len(p.Items) != 2 || p.NextCursor != "b" {
		t.Errorf("full page: %+v", p)
	}
	if p := NewPage([]string{"c", "b"}, 2, id); len(p.Items) != 2 || p.NextCursor != "" {
		t.Errorf("last page: %+v", p)
	}
	if p := NewPage[string](nil, 2, id); p.Items == nil {
		t.Error("an empty page must encode as []")
	}
	for query, valid := range map[string]bool{"": true, "limit=100": true, "limit=0": false, "limit=101": false, "limit=x": false} {
		if _, _, err := PageParams(httptest.NewRequest("GET", "/?"+query, nil)); (err == nil) != valid {
			t.Errorf("%q: %v", query, err)
		}
	}
}
