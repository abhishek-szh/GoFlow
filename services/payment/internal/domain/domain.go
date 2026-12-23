// Package domain holds the rules of payments.
package domain

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Status is the state of a payment.
type Status string

// Payment states. Pending includes "we do not know yet".
const (
	Pending    Status = "PENDING"
	Authorized Status = "AUTHORIZED"
	Succeeded  Status = "SUCCEEDED"
	Failed     Status = "FAILED"
	Refunded   Status = "REFUNDED"
)

// Payment is the single charge of one order. NextAttemptAt is when a worker
// next has to settle it with the provider; it is nil while nothing is open.
type Payment struct {
	ID                string     `json:"paymentId" bson:"_id"`
	OrderID           string     `json:"orderId" bson:"orderId"`
	CustomerID        string     `json:"customerId" bson:"customerId"`
	Amount            int64      `json:"amount" bson:"amount"`
	Currency          string     `json:"currency" bson:"currency"`
	Status            Status     `json:"status" bson:"status"`
	Reason            string     `json:"reason,omitempty" bson:"reason,omitempty"`
	ProviderReference string     `json:"providerReference,omitempty" bson:"providerReference,omitempty"`
	IdempotencyKey    string     `json:"-" bson:"idempotencyKey"`
	RefundRequested   bool       `json:"refundRequested,omitempty" bson:"refundRequested,omitempty"`
	Attempts          int        `json:"-" bson:"attempts"`
	LastError         string     `json:"-" bson:"lastError,omitempty"`
	NextAttemptAt     *time.Time `json:"-" bson:"nextAttemptAt,omitempty"`
	CreatedAt         time.Time  `json:"createdAt" bson:"createdAt"`
	UpdatedAt         time.Time  `json:"updatedAt" bson:"updatedAt"`
}

// Request asks for a payment.
type Request struct {
	OrderID        string
	CustomerID     string
	Amount         int64
	Currency       string
	IdempotencyKey string
}

// Errors callers can act on.
var (
	ErrInvalid  = errors.New("invalid payment")
	ErrNotFound = errors.New("payment not found")
	ErrConflict = errors.New("conflict")
)

var currency = regexp.MustCompile(`^[A-Z]{3}$`)

// Validate checks a request.
func (r Request) Validate() error {
	switch {
	case r.OrderID == "" || r.CustomerID == "" || r.IdempotencyKey == "":
		return fmt.Errorf("%w: order, customer and idempotency key are required", ErrInvalid)
	case r.Amount < 1:
		return fmt.Errorf("%w: the amount must be positive", ErrInvalid)
	case !currency.MatchString(r.Currency):
		return fmt.Errorf("%w: currency must be a three-letter code", ErrInvalid)
	}
	return nil
}

// Matches reports whether p is the payment r asks for.
func (r Request) Matches(p Payment) bool {
	return r.OrderID == p.OrderID && r.CustomerID == p.CustomerID && r.Amount == p.Amount && r.Currency == p.Currency
}
