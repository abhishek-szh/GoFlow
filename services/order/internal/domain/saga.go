package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"

	"goflow/contracts/events"
	"goflow/pkg/worker"
)

// Step is what the saga is waiting for.
type Step string

// Saga steps.
const (
	ReservingInventory  Step = "RESERVING_INVENTORY"
	ProcessingPayment   Step = "PROCESSING_PAYMENT"
	ConfirmingInventory Step = "CONFIRMING_INVENTORY"
	ReleasingInventory  Step = "RELEASING_INVENTORY"
	RefundingPayment    Step = "REFUNDING_PAYMENT"
	Done                Step = "DONE"
)

// SagaStatus summarises a saga.
type SagaStatus string

// Saga statuses.
const (
	Running      SagaStatus = "RUNNING"
	Compensating SagaStatus = "COMPENSATING"
	Completed    SagaStatus = "COMPLETED" // the order was confirmed
	Aborted      SagaStatus = "ABORTED"   // everything was undone
)

const (
	maxStepDelay = time.Hour
	// StuckAfter retries, a saga is reported as needing attention.
	StuckAfter = 2
	// maxReservationRetries bounds the only step that is safe to give up on.
	maxReservationRetries = 5
)

// ErrNotCancellable is returned once payment may have started.
var ErrNotCancellable = errors.New("the order can no longer be cancelled")

// Saga is the persisted progress of one order. NextCheckAt is when to ask again
// if no answer has come; it is nil once the saga is done.
type Saga struct {
	ID            string     `bson:"_id"`
	OrderID       string     `bson:"orderId"`
	Step          Step       `bson:"step"`
	Status        SagaStatus `bson:"status"`
	RetryCount    int        `bson:"retryCount"`
	LastError     string     `bson:"lastError,omitempty"`
	CorrelationID string     `bson:"correlationId"`
	NextCheckAt   *time.Time `bson:"nextCheckAt,omitempty"`
	CreatedAt     time.Time  `bson:"createdAt"`
	UpdatedAt     time.Time  `bson:"updatedAt"`
}

// Workflow applies events to an order and its saga. Its methods change both in
// memory and return the events to publish; the caller stores all of it in one
// transaction.
type Workflow struct {
	Order *Order
	Saga  *Saga
	// StepTimeout is how long to wait before asking again; it doubles each time.
	StepTimeout time.Duration
}

// Start begins the saga of a new order.
func Start(o *Order, correlationID string, stepTimeout time.Duration, now time.Time) (Workflow, []events.Event) {
	w := Workflow{Order: o, StepTimeout: stepTimeout, Saga: &Saga{ID: uuid.NewString(), OrderID: o.ID, Status: Running, CorrelationID: correlationID, CreatedAt: now}}
	items := make([]events.Item, len(o.Items))
	for i, it := range o.Items {
		items[i] = events.Item{ProductID: it.ProductID, Quantity: it.Quantity, UnitPrice: it.UnitPrice}
	}
	created := events.ForOrder(events.OrderCreated, o.ID, events.OrderCreatedPayload{OrderID: o.ID, CustomerID: o.CustomerID,
		CustomerEmail: o.CustomerEmail, Items: items, TotalAmount: o.TotalAmount, Currency: o.Currency})
	return w, []events.Event{created, w.enter(ReservingInventory, now)}
}

// enter moves to a step and returns the command that step sends.
func (w Workflow) enter(step Step, now time.Time) events.Event {
	w.Saga.Step, w.Saga.RetryCount, w.Saga.UpdatedAt = step, 0, now
	w.schedule(now)
	return w.command()
}

func (w Workflow) schedule(now time.Time) {
	next := now.Add(worker.Backoff(w.Saga.RetryCount, w.StepTimeout, maxStepDelay))
	w.Saga.NextCheckAt = &next
}

func (w Workflow) finish(status SagaStatus, now time.Time) {
	w.Saga.Step, w.Saga.Status, w.Saga.UpdatedAt, w.Saga.NextCheckAt = Done, status, now, nil
}

// command builds the request of the current step. Receivers are idempotent per
// order and answer again when asked again.
func (w Workflow) command() events.Event {
	o := w.Order
	ref := events.OrderReferencePayload{OrderID: o.ID, Reason: w.Saga.LastError}
	switch w.Saga.Step {
	case ReservingInventory:
		items := make([]events.Item, len(o.Items))
		for i, it := range o.Items {
			items[i] = events.Item{ProductID: it.ProductID, Quantity: it.Quantity}
		}
		return events.ForOrder(events.InventoryReservationRequested, o.ID, events.ReservationRequestedPayload{OrderID: o.ID, Items: items})
	case ProcessingPayment:
		return events.ForOrder(events.PaymentRequested, o.ID, events.PaymentRequestedPayload{OrderID: o.ID, CustomerID: o.CustomerID, Amount: o.TotalAmount, Currency: o.Currency})
	case ConfirmingInventory:
		return events.ForOrder(events.InventoryConfirmationRequested, o.ID, ref)
	case ReleasingInventory:
		return events.ForOrder(events.InventoryReleaseRequested, o.ID, ref)
	case RefundingPayment:
		return events.ForOrder(events.PaymentRefundRequested, o.ID, ref)
	}
	panic("no command for step " + string(w.Saga.Step))
}

func (w Workflow) outcome(eventType, reason string) events.Event {
	o := w.Order
	return events.ForOrder(eventType, o.ID, events.OrderOutcomePayload{OrderID: o.ID, CustomerID: o.CustomerID, TotalAmount: o.TotalAmount, Currency: o.Currency, Reason: reason})
}

// Handle applies an answer from another service. It reports false for an answer
// the current step is not waiting for: a late repeat, which is ignored.
func (w Workflow) Handle(eventType, reason string, now time.Time) (out []events.Event, handled bool, err error) {
	o, s := w.Order, w.Saga
	switch {
	case s.Step == ReservingInventory && eventType == events.InventoryReserved:
		if err := errors.Join(o.moveTo(InventoryReserved, "", now), o.moveTo(PaymentPending, "", now)); err != nil {
			return nil, false, err
		}
		return []events.Event{w.enter(ProcessingPayment, now)}, true, nil

	case s.Step == ReservingInventory && eventType == events.InventoryReservationFailed:
		if err := o.moveTo(Rejected, reason, now); err != nil {
			return nil, false, err
		}
		s.LastError = reason
		w.finish(Aborted, now)
		return []events.Event{w.outcome(events.OrderRejected, reason)}, true, nil

	case s.Step == ProcessingPayment && eventType == events.PaymentSucceeded:
		return []events.Event{w.enter(ConfirmingInventory, now)}, true, nil

	case s.Step == ProcessingPayment && eventType == events.PaymentFailed:
		return []events.Event{w.compensate(ReleasingInventory, reason, now)}, true, nil

	case s.Step == ConfirmingInventory && eventType == events.InventoryConfirmed:
		if err := o.moveTo(Confirmed, "", now); err != nil {
			return nil, false, err
		}
		w.finish(Completed, now)
		return []events.Event{w.outcome(events.OrderConfirmed, "")}, true, nil

	// Paid, but the stock is gone, typically because the reservation expired.
	case s.Step == ConfirmingInventory && eventType == events.InventoryConfirmationFailed:
		return []events.Event{w.compensate(RefundingPayment, reason, now)}, true, nil

	case s.Step == ReleasingInventory && eventType == events.InventoryReleased,
		s.Step == RefundingPayment && eventType == events.PaymentRefunded:
		w.finish(Aborted, now)
		if o.Status == Cancelled {
			return nil, true, nil // announced when it was cancelled
		}
		if err := o.moveTo(Failed, s.LastError, now); err != nil {
			return nil, false, err
		}
		return []events.Event{w.outcome(events.OrderFailed, s.LastError)}, true, nil
	}
	return nil, false, nil
}

func (w Workflow) compensate(step Step, reason string, now time.Time) events.Event {
	w.Saga.Status, w.Saga.LastError = Compensating, reason
	return w.enter(step, now)
}

// Cancel stops an order that is still waiting for stock. The release request
// follows the reservation request on the same partition, so it cannot overtake it.
func (w Workflow) Cancel(now time.Time) ([]events.Event, error) {
	if w.Saga.Step != ReservingInventory {
		return nil, ErrNotCancellable
	}
	const reason = "cancelled by customer"
	if err := w.Order.moveTo(Cancelled, reason, now); err != nil {
		return nil, err
	}
	return []events.Event{w.outcome(events.OrderCancelled, reason), w.compensate(ReleasingInventory, reason, now)}, nil
}

// Retry asks again after a step got no answer in time. Silence never counts as
// failure: only the reservation, which costs nothing to undo, is given up.
func (w Workflow) Retry(now time.Time) []events.Event {
	s := w.Saga
	if s.NextCheckAt == nil || now.Before(*s.NextCheckAt) {
		return nil
	}
	if s.Step == ReservingInventory && s.RetryCount >= maxReservationRetries {
		return []events.Event{w.compensate(ReleasingInventory, "inventory did not answer in time", now)}
	}
	s.RetryCount++
	s.UpdatedAt = now
	w.schedule(now)
	return []events.Event{w.command()}
}
