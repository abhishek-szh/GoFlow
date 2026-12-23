package catalog

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"goflow/pkg/auth"
)

func TestPricesAndCircuitBreaker(t *testing.T) {
	signer, err := auth.NewSigner("order", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier("order=" + signer.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	var calls, fail atomic.Int64
	server := httptest.NewServer(verifier.Require(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1); fail.Load() > 0 {
			fail.Add(-1)
			w.WriteHeader(500)
			return
		}
		if r.URL.Query().Get("ids") != "a,b" {
			t.Errorf("query %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{"prices":[{"productId":"a","price":5,"currency":"EUR"}]}`))
	}), auth.Service))
	defer server.Close()
	c := New(server.URL, signer)
	ask := func() error {
		p, err := c.Prices(context.Background(), []string{"a", "b"})
		if err == nil && (len(p) != 1 || p["a"].Amount != 5) {
			t.Errorf("got %v", p)
		}
		return err
	}
	if err := ask(); err != nil {
		t.Fatal(err)
	}
	fail.Store(1)
	if err := ask(); err != nil {
		t.Errorf("one failure was not retried: %v", err)
	}
	fail.Store(1000)
	calls.Store(0)
	for range 20 {
		if ask() == nil {
			t.Error("no error from a failing service")
		}
	}
	if n := calls.Load(); n != 5 {
		t.Errorf("%d calls reached the failing service, want 5", n)
	}
	if err := ask(); err == nil || !strings.Contains(err.Error(), "open") {
		t.Errorf("the circuit is not open: %v", err)
	}
}
