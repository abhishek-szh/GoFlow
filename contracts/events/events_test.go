package events

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

var samples = map[string]any{
	OrderCreated: OrderCreatedPayload{OrderID: "o", CustomerID: "c", CustomerEmail: "a@b.co",
		Items: []Item{{ProductID: "p", Quantity: 1, UnitPrice: 5}}, TotalAmount: 5, Currency: "EUR"},
	InventoryReservationRequested:  ReservationRequestedPayload{OrderID: "o", Items: []Item{{ProductID: "p", Quantity: 1}}},
	InventoryConfirmationRequested: OrderReferencePayload{OrderID: "o"},
	InventoryReleaseRequested:      OrderReferencePayload{OrderID: "o", Reason: "r"},
	PaymentRefundRequested:         OrderReferencePayload{OrderID: "o", Reason: "r"},
	PaymentRequested:               PaymentRequestedPayload{OrderID: "o", CustomerID: "c", Amount: 5, Currency: "EUR"},
	OrderConfirmed:                 OrderOutcomePayload{OrderID: "o", CustomerID: "c", TotalAmount: 5, Currency: "EUR"},
	OrderRejected:                  OrderOutcomePayload{OrderID: "o", CustomerID: "c", TotalAmount: 5, Currency: "EUR", Reason: "r"},
	OrderFailed:                    OrderOutcomePayload{OrderID: "o", CustomerID: "c", TotalAmount: 5, Currency: "EUR", Reason: "r"},
	OrderCancelled:                 OrderOutcomePayload{OrderID: "o", CustomerID: "c", TotalAmount: 5, Currency: "EUR"},
	InventoryReserved:              InventoryPayload{OrderID: "o", ReservationID: "r"},
	InventoryReservationFailed:     InventoryPayload{OrderID: "o", ReservationID: "r", Reason: "r"},
	InventoryConfirmed:             InventoryPayload{OrderID: "o", ReservationID: "r"},
	InventoryConfirmationFailed:    InventoryPayload{OrderID: "o", ReservationID: "r", Reason: "r"},
	InventoryReleased:              InventoryPayload{OrderID: "o", ReservationID: "r"},
	PaymentSucceeded:               PaymentPayload{OrderID: "o", PaymentID: "p", CustomerID: "c", Amount: 5, Currency: "EUR"},
	PaymentFailed:                  PaymentPayload{OrderID: "o", PaymentID: "p", CustomerID: "c", Amount: 5, Currency: "EUR", Reason: "r"},
	PaymentRefunded:                PaymentPayload{OrderID: "o", PaymentID: "p", CustomerID: "c", Amount: 5, Currency: "EUR"},
	NotificationRequested:          NotificationPayload{NotificationID: "n", OrderID: "o", Channel: "EMAIL", TemplateID: "t"},
	NotificationSent:               NotificationPayload{NotificationID: "n", OrderID: "o", Channel: "IN_APP", TemplateID: "t"},
	NotificationFailed:             NotificationPayload{NotificationID: "n", OrderID: "o", Channel: "EMAIL", TemplateID: "t", Reason: "r"},
}

func TestEveryEventMatchesTheSchemaAndRoundTrips(t *testing.T) {
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	schema, err := compiler.Compile("../schemas/events.v1.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	validate := func(data []byte) error {
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
		if err != nil {
			return err
		}
		return schema.Validate(doc)
	}
	if n := len(schema.Properties["eventType"].Enum.Values); n != len(samples) {
		t.Errorf("the schema lists %d event types, the test covers %d", n, len(samples))
	}

	for eventType, payload := range samples {
		t.Run(eventType, func(t *testing.T) {
			env, err := Wrap(ForOrder(eventType, "o", payload), "order", "corr", "cause")
			if err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(env)
			if err != nil {
				t.Fatal(err)
			}
			if err := validate(data); err != nil {
				t.Error(err)
			}
			got, err := Parse(data)
			if err != nil || got.EventID != env.EventID || !bytes.Equal(got.Payload, env.Payload) {
				t.Errorf("round trip: %+v, %v", got, err)
			}
			env.Payload = json.RawMessage(`{}`)
			data, _ = json.Marshal(env)
			if validate(data) == nil {
				t.Error("the schema accepts an empty payload")
			}
		})
	}
}

func TestParseRejects(t *testing.T) {
	valid, _ := Wrap(ForOrder(OrderConfirmed, "o", struct{}{}), "order", "c", "")
	for name, change := range map[string]func(*Envelope){
		"missing id":          func(e *Envelope) { e.EventID = "" },
		"missing correlation": func(e *Envelope) { e.CorrelationID = "" },
		"future version":      func(e *Envelope) { e.EventVersion = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			e := valid
			change(&e)
			data, _ := json.Marshal(e)
			if _, err := Parse(data); err == nil {
				t.Error("accepted")
			}
		})
	}
	if _, err := Parse([]byte("not json")); err == nil {
		t.Error("accepted invalid JSON")
	}
}
