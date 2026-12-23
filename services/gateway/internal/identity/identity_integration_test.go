//go:build integration

package identity

import (
	"encoding/base64"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"golang.org/x/crypto/bcrypt"

	"goflow/pkg/auth"
	"goflow/pkg/testkit"
)

const password = "correct horse battery"

func setup(t *testing.T) (*Service, *auth.Verifier) {
	t.Helper()
	t.Parallel()
	signer, err := auth.NewSigner("gateway", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	v, err := auth.NewVerifier("gateway=" + signer.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(testkit.Context(t), testkit.Mongo(t), signer, time.Minute, bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	return s, v
}

func TestRegisterAndLogin(t *testing.T) {
	s, v := setup(t)
	ctx := testkit.Context(t)
	u, err := s.Register(ctx, " Alice@Example.com ", "Alice", password, auth.Customer)
	if err != nil || u.Email != "alice@example.com" {
		t.Fatal(u, err)
	}
	tokens, err := s.Login(ctx, "ALICE@example.com", password)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := v.Verify(tokens.AccessToken); err != nil || p != (auth.Principal{ID: u.ID, Email: u.Email, Role: auth.Customer}) {
		t.Errorf("token for %+v, %v", p, err)
	}
	for _, c := range [][2]string{{"alice@example.com", "wrong password"}, {"nobody@example.com", password}} {
		if _, err := s.Login(ctx, c[0], c[1]); !errors.Is(err, ErrCredentials) {
			t.Errorf("%v: %v", c, err)
		}
	}
	if _, err := s.Register(ctx, "alice@example.com", "Mallory", password, auth.Customer); !errors.Is(err, ErrEmailTaken) {
		t.Errorf("second account: %v", err)
	}
	for name, c := range map[string][3]string{"email": {"nope", "n", password}, "name": {"a@b.co", "", password}, "short": {"a@b.co", "n", "short"}, "long": {"a@b.co", "n", strings.Repeat("x", 73)}} {
		if _, err := s.Register(ctx, c[0], c[1], c[2], auth.Customer); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	raw, err := s.sessions.FindOne(ctx, bson.M{}).Raw()
	if err != nil || strings.Contains(raw.String(), tokens.RefreshToken) {
		t.Errorf("the refresh token is stored in the clear (%v)", err)
	}
}

func TestEnsureAdmin(t *testing.T) {
	s, _ := setup(t)
	ctx := testkit.Context(t)
	for _, p := range []string{password, "another long password"} { // a later start changes nothing
		if err := s.EnsureAdmin(ctx, testkit.Log(), "Admin@example.com", p); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Login(ctx, "admin@example.com", password); err != nil {
		t.Error(err)
	}
	if _, err := s.Register(ctx, "a@b.co", "A", password, auth.Customer); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureAdmin(ctx, testkit.Log(), "a@b.co", password); err == nil {
		t.Error("a customer's address was accepted for the administrator")
	}
}

func TestRefreshRotatesAndDetectsTheft(t *testing.T) {
	s, _ := setup(t)
	ctx := testkit.Context(t)
	if _, err := s.Register(ctx, "a@b.co", "A", password, auth.Customer); err != nil {
		t.Fatal(err)
	}
	first, err := s.Login(ctx, "a@b.co", password)
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.Login(ctx, "a@b.co", password)
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Refresh(ctx, first.RefreshToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Refresh(ctx, first.RefreshToken); !errors.Is(err, ErrSession) {
		t.Errorf("a used token worked again: %v", err)
	}
	if _, err := s.Refresh(ctx, second.RefreshToken); !errors.Is(err, ErrSession) {
		t.Errorf("the stolen session is still alive: %v", err)
	}
	if other, err = s.Refresh(ctx, other.RefreshToken); err != nil {
		t.Errorf("another device was signed out: %v", err)
	}
	if err := errors.Join(s.Logout(ctx, other.RefreshToken), s.Logout(ctx, "unknown")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Refresh(ctx, other.RefreshToken); !errors.Is(err, ErrSession) {
		t.Errorf("signed out but still valid: %v", err)
	}
}

func TestConcurrentRefreshWorksOnce(t *testing.T) {
	s, _ := setup(t)
	ctx := testkit.Context(t)
	if _, err := s.Register(ctx, "a@b.co", "A", password, auth.Customer); err != nil {
		t.Fatal(err)
	}
	tokens, err := s.Login(ctx, "a@b.co", password)
	if err != nil {
		t.Fatal(err)
	}
	var ok atomic.Int64
	testkit.Together(10, func(int) {
		if _, err := s.Refresh(ctx, tokens.RefreshToken); err == nil {
			ok.Add(1)
		}
	})
	if ok.Load() != 1 {
		t.Errorf("one token was exchanged %d times", ok.Load())
	}
}
