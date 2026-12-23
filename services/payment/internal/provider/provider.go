// Package provider talks to the company that moves the money. The only
// implementation is a simulator: no real payment is ever made.
package provider

import (
	"context"
	"errors"
)

// State is what the provider knows about a charge.
type State string

// Provider states.
const (
	Unknown    State = "UNKNOWN" // never heard of it, so nothing was charged
	Authorized State = "AUTHORIZED"
	Captured   State = "CAPTURED"
	Declined   State = "DECLINED"
	Refunded   State = "REFUNDED"
)

// Charge is the provider's view of one payment.
type Charge struct {
	State     State
	Reference string
	Reason    string
}

// ErrUnavailable means the request was not carried out. Any other error leaves
// the outcome open: only Lookup can tell what happened.
var ErrUnavailable = errors.New("payment provider unavailable")

// Provider is implemented per payment company. key identifies the payment;
// repeating a call with the same key must not repeat its effect.
type Provider interface {
	Authorize(ctx context.Context, key string, amount int64, currency string) (Charge, error)
	Capture(ctx context.Context, key string) (Charge, error)
	Refund(ctx context.Context, key string) (Charge, error)
	Lookup(ctx context.Context, key string) (Charge, error)
}
