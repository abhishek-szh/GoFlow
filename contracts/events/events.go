// Package events defines the versioned event contracts exchanged over Kafka.
// contracts/schemas/events.v1.schema.json describes the same format.
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Topics. Each has exactly one producing service.
const (
	OrderTopic        = "goflow.order.events.v1"
	InventoryTopic    = "goflow.inventory.events.v1"
	PaymentTopic      = "goflow.payment.events.v1"
	NotificationTopic = "goflow.notification.events.v1"
	DeadLetterTopic   = "goflow.dead-letter.v1"
)

// Event types. The "...Requested" ones are saga commands to another service.
const (
	OrderCreated                   = "OrderCreated"
	InventoryReservationRequested  = "InventoryReservationRequested"
	InventoryConfirmationRequested = "InventoryConfirmationRequested"
	InventoryReleaseRequested      = "InventoryReleaseRequested"
	PaymentRequested               = "PaymentRequested"
	PaymentRefundRequested         = "PaymentRefundRequested"
	OrderConfirmed                 = "OrderConfirmed"
	OrderRejected                  = "OrderRejected"
	OrderFailed                    = "OrderFailed"
	OrderCancelled                 = "OrderCancelled"

	InventoryReserved           = "InventoryReserved"
	InventoryReservationFailed  = "InventoryReservationFailed"
	InventoryConfirmed          = "InventoryConfirmed"
	InventoryConfirmationFailed = "InventoryConfirmationFailed"
	InventoryReleased           = "InventoryReleased"

	PaymentSucceeded = "PaymentSucceeded"
	PaymentFailed    = "PaymentFailed"
	PaymentRefunded  = "PaymentRefunded"

	NotificationRequested = "NotificationRequested"
	NotificationSent      = "NotificationSent"
	NotificationFailed    = "NotificationFailed"
)

// Version is the version of every payload in this package. Adding an optional
// field keeps it; anything else needs a new version and a new topic.
const Version = 1

// Envelope wraps every event.
type Envelope struct {
	EventID       string          `json:"eventId"`
	EventType     string          `json:"eventType"`
	EventVersion  int             `json:"eventVersion"`
	AggregateID   string          `json:"aggregateId"`
	AggregateType string          `json:"aggregateType"`
	CorrelationID string          `json:"correlationId"`
	CausationID   string          `json:"causationId,omitempty"`
	Timestamp     time.Time       `json:"timestamp"`
	Producer      string          `json:"producer"`
	Payload       json.RawMessage `json:"payload"`
}

// Event is what a service wants to announce; the outbox adds the envelope.
type Event struct {
	Type          string
	AggregateType string
	AggregateID   string
	Payload       any
}

// ForOrder builds an event partitioned by order ID, which keeps all events of
// one order from one producer in sequence.
func ForOrder(eventType, orderID string, payload any) Event {
	return Event{Type: eventType, AggregateType: "order", AggregateID: orderID, Payload: payload}
}

// Wrap puts e in an envelope with a new, time-ordered ID.
func Wrap(e Event, producer, correlationID, causationID string) (Envelope, error) {
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return Envelope{}, fmt.Errorf("encode %s: %w", e.Type, err)
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{
		EventID: id.String(), EventType: e.Type, EventVersion: Version,
		AggregateID: e.AggregateID, AggregateType: e.AggregateType,
		CorrelationID: correlationID, CausationID: causationID,
		Timestamp: time.Now().UTC(), Producer: producer, Payload: payload,
	}, nil
}

// Parse decodes and validates an envelope.
func Parse(data []byte) (Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(data, &e); err != nil {
		return e, fmt.Errorf("decode envelope: %w", err)
	}
	switch {
	case e.EventID == "" || e.EventType == "" || e.AggregateID == "" || e.AggregateType == "" ||
		e.CorrelationID == "" || e.Producer == "" || e.Timestamp.IsZero() || len(e.Payload) == 0:
		return e, errors.New("envelope is missing a required field")
	case e.EventVersion != Version:
		return e, fmt.Errorf("unsupported event version %d", e.EventVersion)
	}
	return e, nil
}

// Item is a product line. UnitPrice is in minor units, such as cents.
type Item struct {
	ProductID string `json:"productId"`
	Quantity  int64  `json:"quantity"`
	UnitPrice int64  `json:"unitPrice,omitempty"`
}

// OrderCreatedPayload is the only payload that carries the customer's email.
type OrderCreatedPayload struct {
	OrderID       string `json:"orderId"`
	CustomerID    string `json:"customerId"`
	CustomerEmail string `json:"customerEmail"`
	Items         []Item `json:"items"`
	TotalAmount   int64  `json:"totalAmount"`
	Currency      string `json:"currency"`
}

// ReservationRequestedPayload asks for stock for a whole order.
type ReservationRequestedPayload struct {
	OrderID string `json:"orderId"`
	Items   []Item `json:"items"`
}

// OrderReferencePayload is used by commands that need only the order.
type OrderReferencePayload struct {
	OrderID string `json:"orderId"`
	Reason  string `json:"reason,omitempty"`
}

// PaymentRequestedPayload asks for one charge for the order.
type PaymentRequestedPayload struct {
	OrderID    string `json:"orderId"`
	CustomerID string `json:"customerId"`
	Amount     int64  `json:"amount"`
	Currency   string `json:"currency"`
}

// OrderOutcomePayload announces a final order state.
type OrderOutcomePayload struct {
	OrderID     string `json:"orderId"`
	CustomerID  string `json:"customerId"`
	TotalAmount int64  `json:"totalAmount"`
	Currency    string `json:"currency"`
	Reason      string `json:"reason,omitempty"`
}

// InventoryPayload is the inventory service's answer about a reservation.
type InventoryPayload struct {
	OrderID       string `json:"orderId"`
	ReservationID string `json:"reservationId"`
	Reason        string `json:"reason,omitempty"`
}

// PaymentPayload is the payment service's answer about a payment.
type PaymentPayload struct {
	OrderID    string `json:"orderId"`
	PaymentID  string `json:"paymentId"`
	CustomerID string `json:"customerId"`
	Amount     int64  `json:"amount"`
	Currency   string `json:"currency"`
	Reason     string `json:"reason,omitempty"`
}

// NotificationPayload describes one notification on one channel.
type NotificationPayload struct {
	NotificationID string `json:"notificationId"`
	OrderID        string `json:"orderId"`
	Channel        string `json:"channel"`
	TemplateID     string `json:"templateId"`
	Reason         string `json:"reason,omitempty"`
}
