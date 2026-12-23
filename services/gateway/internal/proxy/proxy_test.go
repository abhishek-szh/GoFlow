package proxy

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"goflow/pkg/auth"
	"goflow/pkg/cache"
	"goflow/pkg/httpx"
	"goflow/pkg/testkit"
	"goflow/services/gateway/internal/ratelimit"
)

func code(w *httptest.ResponseRecorder) string {
	var body struct{ Error struct{ Code string } }
	_ = json.Unmarshal(w.Body.Bytes(), &body)
	return body.Error.Code
}

func forward(t *testing.T, target string, r *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	httpx.Middleware(testkit.Log(), New(u, 50*time.Millisecond, testkit.Log())).ServeHTTP(w, r)
	return w
}

func TestForwarding(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			time.Sleep(200 * time.Millisecond)
		}
		for k, want := range map[string]string{httpx.RequestIDHeader: "req-1", "X-Forwarded-For": "192.0.2.1", "Idempotency-Key": "k"} {
			if got := r.Header.Get(k); got != want {
				t.Errorf("%s is %q, want %q", k, got, want)
			}
		}
		w.Header().Set(httpx.RequestIDHeader, "from-upstream")
		w.WriteHeader(http.StatusTeapot)
	}))
	defer upstream.Close()
	request := func(path string) *http.Request {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set(httpx.RequestIDHeader, "req-1")
		r.Header.Set("X-Forwarded-For", "spoofed")
		r.Header.Set("Idempotency-Key", "k")
		return r
	}
	w := forward(t, upstream.URL, request("/x"))
	if ids := w.Header().Values(httpx.RequestIDHeader); w.Code != http.StatusTeapot || len(ids) != 1 || ids[0] != "req-1" {
		t.Errorf("%d %v", w.Code, ids)
	}
	if w := forward(t, upstream.URL, request("/slow")); w.Code != 504 || code(w) != "UPSTREAM_TIMEOUT" {
		t.Errorf("slow upstream: %d %s", w.Code, w.Body)
	}
	if w := forward(t, "http://127.0.0.1:1", request("/x")); w.Code != 502 || code(w) != "UPSTREAM_UNAVAILABLE" {
		t.Errorf("no upstream: %d %s", w.Code, w.Body)
	}
}

// Every route is listed with who may use it, so that a change of access rules
// has to be made here as well.
func TestAccessRules(t *testing.T) {
	signer, err := auth.NewSigner("gateway", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	v, _ := auth.NewVerifier("gateway=" + signer.PublicKey())
	redis := cache.NewClient("127.0.0.1:1", "") // reads and writes fail open
	defer func() { _ = redis.Close() }()
	ok := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	mux := http.NewServeMux()
	Routes(mux, v, ratelimit.New(redis, v, nil, testkit.Log()), Limits{Auth: 1, Read: 1, Write: 1}, Upstreams{ok, ok, ok, ok})

	const public, user, admin = "public", "user", "admin"
	for route, access := range map[string]string{
		"GET /api/v1/inventory/products": public, "GET /api/v1/inventory/products/1": public, "GET /api/v1/inventory/1": public,
		"POST /api/v1/orders": user, "GET /api/v1/orders": user, "GET /api/v1/orders/1": user, "POST /api/v1/orders/1/cancel": user,
		"GET /api/v1/payments/1": user, "GET /api/v1/payments/order/1": user, "GET /api/v1/notifications": user,
		"POST /api/v1/payments": admin, "POST /api/v1/inventory/products": admin, "PUT /api/v1/inventory/products/1": admin, "POST /api/v1/inventory/1/adjustments": admin,
		"POST /api/v1/inventory/reservations": admin, "GET /api/v1/inventory/reservations/1": admin,
		"POST /api/v1/inventory/reservations/1/release": admin, "POST /api/v1/inventory/reservations/1/confirm": admin,
	} {
		want := map[string]map[string]int{public: {"": 200, "CUSTOMER": 200, "ADMIN": 200}, user: {"": 401, "CUSTOMER": 200, "ADMIN": 200}, admin: {"": 401, "CUSTOMER": 403, "ADMIN": 200}}[access]
		method, path, _ := strings.Cut(route, " ")
		for role, status := range want {
			r := httptest.NewRequest(method, path, nil)
			if role != "" {
				token, err := signer.Sign(auth.Principal{ID: "x", Role: auth.Role(role)}, time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				r.Header.Set("Authorization", "Bearer "+token)
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != status {
				t.Errorf("%s as %q: %d, want %d", route, role, w.Code, status)
			}
		}
	}
	w := httptest.NewRecorder()
	if mux.ServeHTTP(w, httptest.NewRequest("GET", "/internal/v1/prices", nil)); w.Code != 404 {
		t.Errorf("an internal endpoint is public: %d", w.Code)
	}
}

func TestCORS(t *testing.T) {
	h := CORS([]string{"https://shop.example"}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }))
	for _, tt := range []struct {
		method, origin string
		status         int
		allow          string
	}{{"GET", "https://shop.example", 418, "https://shop.example"}, {"GET", "https://evil.example", 418, ""}, {"OPTIONS", "https://shop.example", 204, "https://shop.example"}, {"OPTIONS", "https://evil.example", 204, ""}} {
		r := httptest.NewRequest(tt.method, "/", nil)
		r.Header.Set("Origin", tt.origin)
		if tt.method == "OPTIONS" {
			r.Header.Set("Access-Control-Request-Method", "POST")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tt.status || w.Header().Get("Access-Control-Allow-Origin") != tt.allow {
			t.Errorf("%+v: %d %v", tt, w.Code, w.Header())
		}
	}
}
