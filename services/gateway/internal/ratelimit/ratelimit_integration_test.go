//go:build integration

package ratelimit

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"goflow/pkg/auth"
	"goflow/pkg/cache"
	"goflow/pkg/testkit"
)

func gateway(t *testing.T, addr string, signer *auth.Signer, p Policy) http.Handler {
	t.Helper()
	client := cache.NewClient(addr, testkit.Env(t, "REDIS_PASSWORD"))
	t.Cleanup(func() { _ = client.Close() })
	v, err := auth.NewVerifier("gateway=" + signer.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	return New(client, v, nil, testkit.Log()).Limit(p, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
}

func newSigner(t *testing.T) *auth.Signer {
	s, err := auth.NewSigner("gateway", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func send(t *testing.T, h http.Handler, s *auth.Signer, user, ip string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = ip + ":1234"
	if user != "" {
		token, err := s.Sign(auth.Principal{ID: user, Role: auth.Customer}, time.Minute)
		if err != nil {
			t.Error(err)
		}
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestLimitIsSharedByInstancesAndSeparatePerClient(t *testing.T) {
	s, p := newSigner(t), Policy{Category: uuid.NewString(), PerMinute: 10}
	instances := []http.Handler{gateway(t, "localhost:6379", s, p), gateway(t, "localhost:6379", s, p)}
	var allowed, limited atomic.Int64
	testkit.Together(40, func(i int) {
		w := send(t, instances[i%2], s, "alice", "192.0.2."+strconv.Itoa(i))
		switch w.Code {
		case 200:
			allowed.Add(1)
		case 429:
			limited.Add(1)
			if n, err := strconv.Atoi(w.Header().Get("Retry-After")); err != nil || n < 1 || n > 60 {
				t.Errorf("Retry-After %q", w.Header().Get("Retry-After"))
			}
		}
	})
	if allowed.Load() != 10 || limited.Load() != 30 {
		t.Errorf("%d allowed, %d limited", allowed.Load(), limited.Load())
	}
	if w := send(t, instances[0], s, "bob", "192.0.2.1"); w.Code != 200 {
		t.Errorf("alice's requests count against bob: %d", w.Code)
	}
	if w := send(t, instances[0], s, "", "192.0.2.1"); w.Code != 200 {
		t.Errorf("alice's requests count against her address: %d", w.Code)
	}
}

func TestCapacityReturns(t *testing.T) {
	s := newSigner(t)
	h := gateway(t, "localhost:6379", s, Policy{Category: uuid.NewString(), PerMinute: 300}) // one per 200 ms
	for i := 0; send(t, h, s, "a", "192.0.2.1").Code == 200; i++ {
		if i > 10_000 {
			t.Fatal("never limited")
		}
	}
	time.Sleep(250 * time.Millisecond)
	if w := send(t, h, s, "a", "192.0.2.1"); w.Code != 200 {
		t.Errorf("still limited: %d", w.Code)
	}
}

func TestSignInIsCountedByAddress(t *testing.T) {
	s := newSigner(t)
	h := gateway(t, "localhost:6379", s, Policy{Category: uuid.NewString(), PerMinute: 2, ByIP: true})
	codes := []int{send(t, h, s, "a", "192.0.2.1").Code, send(t, h, s, "b", "192.0.2.1").Code, send(t, h, s, "c", "192.0.2.1").Code}
	if codes[1] != 200 || codes[2] != 429 {
		t.Errorf("got %v", codes)
	}
}

func TestRedisDown(t *testing.T) {
	s := newSigner(t)
	if w := send(t, gateway(t, "localhost:1", s, Policy{Category: "x", PerMinute: 1}), s, "", "192.0.2.1"); w.Code != 200 {
		t.Errorf("fail open: %d", w.Code)
	}
	if w := send(t, gateway(t, "localhost:1", s, Policy{Category: "x", PerMinute: 1, FailClosed: true}), s, "", "192.0.2.1"); w.Code != 503 || w.Header().Get("Retry-After") == "" {
		t.Errorf("fail closed: %d", w.Code)
	}
}
