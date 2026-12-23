// Package auth issues and verifies access tokens.
//
// Every issuer signs with its own Ed25519 key and verifiers hold only public
// keys. The gateway may issue user tokens; any other issuer may only identify
// itself, with the SERVICE role. A compromised service therefore cannot
// impersonate a customer.
package auth

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"goflow/pkg/httpx"
)

// Role decides what a principal may do.
type Role string

// Roles.
const (
	Customer Role = "CUSTOMER"
	Admin    Role = "ADMIN"
	Service  Role = "SERVICE"
)

const (
	audience   = "goflow"
	userIssuer = "gateway"
)

// Principal is the authenticated caller.
type Principal struct {
	ID    string
	Email string
	Role  Role
}

// CanAccess reports whether p may see data owned by customerID.
func (p Principal) CanAccess(customerID string) bool {
	return p.Role != Customer || p.ID == customerID
}

type claims struct {
	Role  Role   `json:"role"`
	Email string `json:"email,omitempty"`
	jwt.RegisteredClaims
}

// Signer issues tokens as one issuer.
type Signer struct {
	issuer string
	key    ed25519.PrivateKey
}

// NewSigner takes a base64-encoded 32-byte Ed25519 seed.
func NewSigner(issuer, seed string) (*Signer, error) {
	b, err := base64.StdEncoding.DecodeString(seed)
	if err != nil || len(b) != ed25519.SeedSize {
		return nil, errors.New("must be a base64-encoded 32-byte Ed25519 seed")
	}
	return &Signer{issuer: issuer, key: ed25519.NewKeyFromSeed(b)}, nil
}

// PublicKey returns the base64-encoded key for verifiers.
func (s *Signer) PublicKey() string {
	return base64.StdEncoding.EncodeToString(s.key.Public().(ed25519.PublicKey))
}

// Sign issues a token for p.
func (s *Signer) Sign(p Principal, ttl time.Duration) (string, error) {
	now := time.Now()
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims{Role: p.Role, Email: p.Email, RegisteredClaims: jwt.RegisteredClaims{
		ID: uuid.NewString(), Issuer: s.issuer, Subject: p.ID, Audience: jwt.ClaimStrings{audience},
		IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(ttl))}})
	token.Header["kid"] = s.issuer
	return token.SignedString(s.key)
}

// ServiceToken identifies the signer itself to another service.
func (s *Signer) ServiceToken() (string, error) {
	return s.Sign(Principal{ID: s.issuer, Role: Service}, time.Minute)
}

// Verifier checks tokens against the known issuers.
type Verifier struct {
	keys map[string]ed25519.PublicKey
}

// NewVerifier parses "issuer=key,issuer=key" with base64-encoded public keys.
func NewVerifier(spec string) (*Verifier, error) {
	v := &Verifier{keys: map[string]ed25519.PublicKey{}}
	for _, entry := range strings.Split(spec, ",") {
		issuer, key, _ := strings.Cut(strings.TrimSpace(entry), "=")
		b, err := base64.StdEncoding.DecodeString(key)
		if err != nil || issuer == "" || len(b) != ed25519.PublicKeySize {
			return nil, errors.New("must look like issuer=base64key,issuer=base64key")
		}
		v.keys[issuer] = b
	}
	return v, nil
}

// Verify returns the principal of a valid token.
func (v *Verifier) Verify(token string) (Principal, error) {
	var c claims
	parsed, err := jwt.ParseWithClaims(token, &c, func(t *jwt.Token) (any, error) {
		issuer, _ := t.Header["kid"].(string)
		key, ok := v.keys[issuer]
		if !ok || c.Issuer != issuer {
			return nil, errors.New("unknown issuer")
		}
		return key, nil
	}, jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}), jwt.WithAudience(audience),
		jwt.WithExpirationRequired(), jwt.WithLeeway(5*time.Second))
	if err != nil || !parsed.Valid {
		return Principal{}, fmt.Errorf("invalid token: %w", err)
	}
	isUser := c.Role == Customer || c.Role == Admin
	isSelf := c.Role == Service && c.Subject == c.Issuer
	if c.Subject == "" || (c.Issuer == userIssuer && !isUser) || (c.Issuer != userIssuer && !isSelf) {
		return Principal{}, errors.New("issuer may not grant this role")
	}
	return Principal{ID: c.Subject, Email: c.Email, Role: c.Role}, nil
}

type principalKey struct{}

// From returns the principal set by Require.
func From(ctx context.Context) Principal {
	p, _ := ctx.Value(principalKey{}).(Principal)
	return p
}

// Require lets only callers with one of roles through to next.
func (v *Verifier) Require(next http.Handler, roles ...Role) http.Handler {
	return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		if !strings.EqualFold(scheme, "Bearer") {
			w.Header().Set("WWW-Authenticate", "Bearer")
			return httpx.NewError(http.StatusUnauthorized, "UNAUTHENTICATED", "a bearer token is required")
		}
		p, err := v.Verify(token)
		if err != nil {
			w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
			return httpx.NewError(http.StatusUnauthorized, "UNAUTHENTICATED", "the token is invalid or expired")
		}
		if !slices.Contains(roles, p.Role) {
			return httpx.NewError(http.StatusForbidden, "FORBIDDEN", "your role may not do this")
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, p)))
		return nil
	})
}
