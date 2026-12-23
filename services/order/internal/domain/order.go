// Package domain holds the rules of orders and of the saga that fulfils them.
// It has no I/O.
package domain

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
)

// Status is the state of an order.
type Status string

// Order states.
const (
	Pending           Status = "PENDING"
	InventoryReserved Status = "INVENTORY_RESERVED"
	PaymentPending    Status = "PAYMENT_PENDING"
	Confirmed         Status = "CONFIRMED"
	Rejected          Status = "REJECTED"
	Failed            Status = "FAILED"
	Cancelled         Status = "CANCELLED"
)

var transitions = map[Status][]Status{
	Pending:           {InventoryReserved, Rejected, Failed, Cancelled},
	InventoryReserved: {PaymentPending},
	PaymentPending:    {Confirmed, Failed},
}

// Final reports whether no further transition is possible.
func (s Status) Final() bool { return len(transitions[s]) == 0 }

// Limits that keep every total far below the int64 maximum.
const (
	MaxItems     = 100
	MaxQuantity  = 10_000
	MaxUnitPrice = 100_000_000_000
)

// Item is one product line. Amounts are in minor units, such as cents.
type Item struct {
	ProductID string `json:"productId" bson:"productId"`
	Quantity  int64  `json:"quantity" bson:"quantity"`
	UnitPrice int64  `json:"unitPrice" bson:"unitPrice"`
	Subtotal  int64  `json:"subtotal" bson:"subtotal"`
}

// StatusChange is one entry of an order's history.
type StatusChange struct {
	Status Status    `json:"status" bson:"status"`
	At     time.Time `json:"at" bson:"at"`
	Reason string    `json:"reason,omitempty" bson:"reason,omitempty"`
}

// Order is the aggregate. Prices are fixed when it is created.
type Order struct {
	ID            string         `json:"id" bson:"_id"`
	CustomerID    string         `json:"customerId" bson:"customerId"`
	CustomerEmail string         `json:"-" bson:"customerEmail"`
	Items         []Item         `json:"items" bson:"items"`
	TotalAmount   int64          `json:"totalAmount" bson:"totalAmount"`
	Currency      string         `json:"currency" bson:"currency"`
	Status        Status         `json:"status" bson:"status"`
	History       []StatusChange `json:"history" bson:"history"`
	CreatedAt     time.Time      `json:"createdAt" bson:"createdAt"`
	UpdatedAt     time.Time      `json:"updatedAt" bson:"updatedAt"`
	Version       int64          `json:"version" bson:"version"`
}

// Line is what a customer asks for.
type Line struct {
	ProductID string `json:"productId"`
	Quantity  int64  `json:"quantity"`
}

// Price is what the catalogue says about a product.
type Price struct {
	Amount   int64
	Currency string
}

// ErrInvalid wraps every validation failure.
var ErrInvalid = errors.New("invalid order")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

// ValidateLines checks a request before any price is known.
func ValidateLines(lines []Line) error {
	if len(lines) == 0 || len(lines) > MaxItems {
		return invalid("an order needs 1 to %d items", MaxItems)
	}
	seen := map[string]bool{}
	for _, l := range lines {
		switch {
		case l.ProductID == "" || len(l.ProductID) > 64:
			return invalid("every item needs a productId")
		case l.Quantity < 1 || l.Quantity > MaxQuantity:
			return invalid("quantity of %s must be between 1 and %d", l.ProductID, MaxQuantity)
		case seen[l.ProductID]:
			return invalid("product %s is listed twice", l.ProductID)
		}
		seen[l.ProductID] = true
	}
	return nil
}

// NewOrder prices lines and creates a pending order.
func NewOrder(customerID, email string, lines []Line, prices map[string]Price, now time.Time) (Order, error) {
	if customerID == "" {
		return Order{}, invalid("a customer is required")
	}
	if err := ValidateLines(lines); err != nil {
		return Order{}, err
	}
	id, err := uuid.NewV7() // time-ordered, so sorting by ID sorts by creation
	if err != nil {
		return Order{}, err
	}
	now = now.UTC().Truncate(time.Millisecond)
	o := Order{ID: id.String(), CustomerID: customerID, CustomerEmail: email, Status: Pending,
		History: []StatusChange{{Status: Pending, At: now}}, CreatedAt: now, UpdatedAt: now, Version: 1}
	for _, l := range lines {
		price, ok := prices[l.ProductID]
		if !ok {
			return Order{}, invalid("product %s is not available", l.ProductID)
		}
		if price.Amount < 1 || price.Amount > MaxUnitPrice {
			return Order{}, invalid("product %s has no valid price", l.ProductID)
		}
		if o.Currency == "" {
			o.Currency = price.Currency
		} else if o.Currency != price.Currency {
			return Order{}, invalid("all products must be priced in one currency")
		}
		item := Item{ProductID: l.ProductID, Quantity: l.Quantity, UnitPrice: price.Amount, Subtotal: price.Amount * l.Quantity}
		o.Items = append(o.Items, item)
		o.TotalAmount += item.Subtotal
	}
	return o, nil
}

func (o *Order) moveTo(next Status, reason string, now time.Time) error {
	if !slices.Contains(transitions[o.Status], next) {
		return fmt.Errorf("order %s cannot go from %s to %s", o.ID, o.Status, next)
	}
	o.Status, o.UpdatedAt = next, now
	o.History = append(o.History, StatusChange{Status: next, At: now, Reason: reason})
	return nil
}
