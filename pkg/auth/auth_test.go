package auth

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func signer(t *testing.T, issuer string, fill byte) *Signer {
	t.Helper()
	s, err := NewSigner(issuer, base64.StdEncoding.EncodeToString([]byte(strings.Repeat(string(fill), 32))))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func sign(t *testing.T, s *Signer, p Principal, ttl time.Duration) string {
	t.Helper()
	token, err := s.Sign(p, ttl)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func TestVerify(t *testing.T) {
	gateway, order, attacker := signer(t, "gateway", 'g'), signer(t, "order", 'o'), signer(t, "gateway", 'x')
	v, err := NewVerifier("gateway=" + gateway.PublicKey() + ", order=" + order.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	customer := Principal{ID: "c1", Email: "a@b.co", Role: Customer}
	valid := sign(t, gateway, customer, time.Minute)
	unsigned, err := jwt.NewWithClaims(jwt.SigningMethodNone, claims{Role: Admin}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatal(err)
	}

	tests := map[string]struct {
		token string
		want  Principal
	}{
		"customer":                  {valid, customer},
		"service":                   {sign(t, order, Principal{ID: "order", Role: Service}, time.Minute), Principal{ID: "order", Role: Service}},
		"expired":                   {sign(t, gateway, customer, -time.Minute), Principal{}},
		"wrong key":                 {sign(t, attacker, customer, time.Minute), Principal{}},
		"tampered":                  {valid[:len(valid)-4] + "AAAA", Principal{}},
		"unsigned":                  {unsigned, Principal{}},
		"service posing as admin":   {sign(t, order, Principal{ID: "x", Role: Admin}, time.Minute), Principal{}},
		"service posing as another": {sign(t, order, Principal{ID: "payment", Role: Service}, time.Minute), Principal{}},
		"gateway granting SERVICE":  {sign(t, gateway, Principal{ID: "gateway", Role: Service}, time.Minute), Principal{}},
		"empty":                     {"", Principal{}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := v.Verify(tt.token)
			if got != tt.want || (err == nil) != (tt.want != Principal{}) {
				t.Errorf("got %+v, %v; want %+v", got, err, tt.want)
			}
		})
	}
}

func TestRequire(t *testing.T) {
	s := signer(t, "gateway", 'g')
	v, _ := NewVerifier("gateway=" + s.PublicKey())
	h := v.Require(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(From(r.Context()).ID))
	}), Admin)
	for name, tt := range map[string]struct {
		header string
		want   int
	}{
		"none":     {"", 401},
		"basic":    {"Basic abc", 401},
		"garbage":  {"Bearer abc", 401},
		"customer": {"Bearer " + sign(t, s, Principal{ID: "c", Role: Customer}, time.Minute), 403},
		"admin":    {"bearer " + sign(t, s, Principal{ID: "a", Role: Admin}, time.Minute), 200},
	} {
		t.Run(name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/", nil)
			r.Header.Set("Authorization", tt.header)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tt.want {
				t.Errorf("status %d, want %d", w.Code, tt.want)
			}
		})
	}
}

func TestCanAccess(t *testing.T) {
	if !(Principal{ID: "a", Role: Customer}).CanAccess("a") || (Principal{ID: "a", Role: Customer}).CanAccess("b") || !(Principal{ID: "x", Role: Admin}).CanAccess("b") {
		t.Error("wrong ownership decision")
	}
}

func TestBadKeys(t *testing.T) {
	for _, spec := range []string{"", "gateway", "gateway=short", "=" + signer(t, "g", 'g').PublicKey()} {
		if _, err := NewVerifier(spec); err == nil {
			t.Errorf("accepted %q", spec)
		}
	}
	if _, err := NewSigner("x", "short"); err == nil {
		t.Error("accepted a short seed")
	}
}
