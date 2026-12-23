// Package domain holds the rules of notifications.
package domain

import (
	"net/mail"
	"time"

	"goflow/contracts/events"
)

// Channel is a way to reach a customer.
type Channel string

// Channels.
const (
	Email Channel = "EMAIL"
	InApp Channel = "IN_APP"
)

// Status is the state of a notification.
type Status string

// Notification states.
const (
	Pending    Status = "PENDING"
	Processing Status = "PROCESSING"
	Sent       Status = "SENT" // handed to the provider named in Provider, no more
	Failed     Status = "FAILED"
)

// Notification is one message on one channel.
type Notification struct {
	ID            string     `json:"notificationId" bson:"_id"`
	CustomerID    string     `json:"customerId" bson:"customerId"`
	OrderID       string     `json:"orderId" bson:"orderId"`
	EventID       string     `json:"eventId" bson:"eventId"`
	Channel       Channel    `json:"channel" bson:"channel"`
	TemplateID    string     `json:"templateId" bson:"templateId"`
	Destination   string     `json:"-" bson:"destination"`
	Subject       string     `json:"subject" bson:"subject"`
	Body          string     `json:"body" bson:"body"`
	Status        Status     `json:"status" bson:"status"`
	Provider      string     `json:"provider,omitempty" bson:"provider,omitempty"`
	AttemptCount  int        `json:"attemptCount" bson:"attemptCount"`
	LastError     string     `json:"-" bson:"lastError,omitempty"`
	NextAttemptAt *time.Time `json:"-" bson:"nextAttemptAt,omitempty"`
	CreatedAt     time.Time  `json:"createdAt" bson:"createdAt"`
	UpdatedAt     time.Time  `json:"updatedAt" bson:"updatedAt"`
}

// TemplateFor maps the events customers hear about to templates.
var TemplateFor = map[string]string{
	events.OrderConfirmed:   "order_confirmed",
	events.OrderRejected:    "order_rejected",
	events.OrderFailed:      "order_failed",
	events.OrderCancelled:   "order_cancelled",
	events.PaymentSucceeded: "payment_succeeded",
	events.PaymentFailed:    "payment_failed",
}

// ValidEmail accepts a bare address only.
func ValidEmail(s string) bool {
	a, err := mail.ParseAddress(s)
	return err == nil && a.Address == s
}
