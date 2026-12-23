// Package domain holds the rules of products, stock and reservations.
package domain

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"
)

// Product is an entry of the catalogue. Price is in minor units.
type Product struct {
	ID          string    `json:"productId" bson:"_id"`
	Name        string    `json:"name" bson:"name"`
	Description string    `json:"description" bson:"description"`
	SKU         string    `json:"sku" bson:"sku"`
	Price       int64     `json:"price" bson:"price"`
	Currency    string    `json:"currency" bson:"currency"`
	Active      bool      `json:"active" bson:"active"`
	CreatedAt   time.Time `json:"createdAt" bson:"createdAt"`
	UpdatedAt   time.Time `json:"updatedAt" bson:"updatedAt"`
}

// Stock counts one product. Available and Reserved never go below zero, and
// confirming a reservation removes its units from Reserved for good.
type Stock struct {
	ProductID string    `json:"productId" bson:"_id"`
	Available int64     `json:"availableQuantity" bson:"available"`
	Reserved  int64     `json:"reservedQuantity" bson:"reserved"`
	Version   int64     `json:"version" bson:"version"`
	UpdatedAt time.Time `json:"updatedAt" bson:"updatedAt"`
}

// Status is the state of a reservation.
type Status string

// Reservation states. Only Reserved can change.
const (
	Reserved  Status = "RESERVED"
	Confirmed Status = "CONFIRMED"
	Released  Status = "RELEASED"
	Expired   Status = "EXPIRED"
	Rejected  Status = "REJECTED" // there was not enough stock
)

// Item is one product line of a reservation.
type Item struct {
	ProductID string `json:"productId" bson:"productId"`
	Quantity  int64  `json:"quantity" bson:"quantity"`
}

// Reservation holds stock for one order. An order has at most one, ever, which
// is what makes every reservation operation idempotent.
type Reservation struct {
	ID        string    `json:"reservationId" bson:"_id"`
	OrderID   string    `json:"orderId" bson:"orderId"`
	Items     []Item    `json:"items" bson:"items"`
	Status    Status    `json:"status" bson:"status"`
	Reason    string    `json:"reason,omitempty" bson:"reason,omitempty"`
	CreatedAt time.Time `json:"createdAt" bson:"createdAt"`
	ExpiresAt time.Time `json:"expiresAt" bson:"expiresAt"`
	UpdatedAt time.Time `json:"updatedAt" bson:"updatedAt"`
}

// Errors callers can act on.
var (
	ErrInvalid  = errors.New("invalid request")
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
)

const (
	maxItems    = 100
	maxQuantity = 10_000
	maxPrice    = 100_000_000_000
	maxStock    = 1_000_000_000
)

var currency = regexp.MustCompile(`^[A-Z]{3}$`)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

// Validate checks the editable fields.
func (p Product) Validate() error {
	switch {
	case p.Name == "" || len(p.Name) > 200:
		return invalid("name must have 1 to 200 characters")
	case len(p.Description) > 5000:
		return invalid("description is too long")
	case p.SKU == "" || len(p.SKU) > 64:
		return invalid("sku must have 1 to 64 characters")
	case p.Price < 1 || p.Price > maxPrice:
		return invalid("price must be between 1 and %d minor units", int64(maxPrice))
	case !currency.MatchString(p.Currency):
		return invalid("currency must be a three-letter code such as EUR")
	}
	return nil
}

// ValidateQuantity checks an absolute amount of stock.
func ValidateQuantity(n int64) error {
	if n < 0 || n > maxStock {
		return invalid("quantity must be between 0 and %d", int64(maxStock))
	}
	return nil
}

// ValidateDelta checks a stock adjustment.
func ValidateDelta(n int64) error {
	if n == 0 || n < -maxStock || n > maxStock {
		return invalid("delta must be a non-zero number up to %d", int64(maxStock))
	}
	return nil
}

// ValidateReservation checks a request for stock.
func ValidateReservation(orderID string, items []Item) error {
	if orderID == "" || len(orderID) > 64 {
		return invalid("orderId is required")
	}
	if len(items) == 0 || len(items) > maxItems {
		return invalid("a reservation needs 1 to %d items", maxItems)
	}
	seen := map[string]bool{}
	for _, it := range items {
		if it.ProductID == "" || seen[it.ProductID] {
			return invalid("every item needs a different productId")
		}
		if it.Quantity < 1 || it.Quantity > maxQuantity {
			return invalid("quantity of %s must be between 1 and %d", it.ProductID, maxQuantity)
		}
		seen[it.ProductID] = true
	}
	return nil
}

// Shortage explains why items cannot be reserved, or returns "".
func Shortage(items []Item, active map[string]bool, stock map[string]Stock) string {
	for _, it := range items {
		if !active[it.ProductID] {
			return fmt.Sprintf("product %s is not available", it.ProductID)
		}
		if have := stock[it.ProductID].Available; have < it.Quantity {
			return fmt.Sprintf("not enough stock of product %s", it.ProductID)
		}
	}
	return ""
}

// SameItems ignores order.
func SameItems(a, b []Item) bool {
	if len(a) != len(b) {
		return false
	}
	for _, it := range a {
		if !slices.Contains(b, it) {
			return false
		}
	}
	return true
}
