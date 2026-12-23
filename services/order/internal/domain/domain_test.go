package domain

import (
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"goflow/contracts/events"
)

var now = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestNewOrderTotals(t *testing.T) {
	prices := map[string]Price{"a": {1999, "EUR"}, "b": {5, "EUR"}, "usd": {5, "USD"}, "free": {0, "EUR"}, "max": {MaxUnitPrice, "EUR"}}
	o, err := NewOrder("c", "a@b.co", []Line{{"a", 3}, {"b", 7}}, prices, now)
	if err != nil {
		t.Fatal(err)
	}
	if o.TotalAmount != 3*1999+7*5 || o.Items[0].Subtotal != 5997 || o.Currency != "EUR" || o.Status != Pending || o.Version != 1 {
		t.Errorf("got %+v", o)
	}
	if limit := float64(MaxUnitPrice) * MaxQuantity * MaxItems; limit > math.MaxInt64 {
		t.Error("the largest allowed order overflows")
	}

	many := make([]Line, MaxItems+1)
	for i := range many {
		many[i] = Line{string(rune('A' + i)), 1}
	}
	for name, lines := range map[string][]Line{
		"no items": nil, "too many": many, "no product": {{"", 1}}, "zero quantity": {{"a", 0}}, "negative": {{"a", -1}},
		"too much": {{"a", MaxQuantity + 1}}, "listed twice": {{"a", 1}, {"a", 1}}, "unknown": {{"x", 1}},
		"mixed currencies": {{"a", 1}, {"usd", 1}}, "no price": {{"free", 1}},
	} {
		if _, err := NewOrder("c", "", lines, prices, now); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := NewOrder("", "", []Line{{"a", 1}}, prices, now); !errors.Is(err, ErrInvalid) {
		t.Errorf("no customer: %v", err)
	}
}

func TestTransitions(t *testing.T) {
	all := []Status{Pending, InventoryReserved, PaymentPending, Confirmed, Rejected, Failed, Cancelled}
	allowed := 0
	for _, from := range all {
		for _, to := range all {
			o := Order{Status: from}
			err := o.moveTo(to, "", now)
			if ok := slices.Contains(transitions[from], to); ok != (err == nil) {
				t.Errorf("%s to %s: %v", from, to, err)
			} else if ok {
				allowed++
			} else if o.Status != from {
				t.Errorf("a refused transition changed the order to %s", o.Status)
			}
		}
	}
	if allowed != 7 {
		t.Errorf("%d transitions allowed, want 7", allowed)
	}
	for _, s := range []Status{Confirmed, Rejected, Failed, Cancelled} {
		if !s.Final() {
			t.Errorf("%s is not final", s)
		}
	}
}

func begin(t *testing.T) (Workflow, []string) {
	t.Helper()
	o, err := NewOrder("c", "a@b.co", []Line{{"a", 1}}, map[string]Price{"a": {100, "EUR"}}, now)
	if err != nil {
		t.Fatal(err)
	}
	w, out := Start(&o, "corr", time.Second, now)
	return w, types(out)
}

func types(evs []events.Event) (names []string) {
	for _, e := range evs {
		names = append(names, e.Type)
	}
	return names
}

func TestSagaPaths(t *testing.T) {
	tests := map[string]struct {
		answers []string
		emits   []string
		order   Status
		saga    SagaStatus
	}{
		"success": {
			[]string{events.InventoryReserved, events.PaymentSucceeded, events.InventoryConfirmed},
			[]string{events.PaymentRequested, events.InventoryConfirmationRequested, events.OrderConfirmed}, Confirmed, Completed},
		"no stock": {
			[]string{events.InventoryReservationFailed}, []string{events.OrderRejected}, Rejected, Aborted},
		"payment declined": {
			[]string{events.InventoryReserved, events.PaymentFailed, events.InventoryReleased},
			[]string{events.PaymentRequested, events.InventoryReleaseRequested, events.OrderFailed}, Failed, Aborted},
		"reservation lost after payment": {
			[]string{events.InventoryReserved, events.PaymentSucceeded, events.InventoryConfirmationFailed, events.PaymentRefunded},
			[]string{events.PaymentRequested, events.InventoryConfirmationRequested, events.PaymentRefundRequested, events.OrderFailed}, Failed, Aborted},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w, first := begin(t)
			if !slices.Equal(first, []string{events.OrderCreated, events.InventoryReservationRequested}) {
				t.Fatalf("start emitted %v", first)
			}
			var emitted []string
			for _, answer := range tt.answers {
				out, handled, err := w.Handle(answer, "why", now)
				if err != nil || !handled {
					t.Fatalf("%s: handled=%v err=%v", answer, handled, err)
				}
				emitted = append(emitted, types(out)...)
				// The same answer again must change nothing.
				if out, handled, err := w.Handle(answer, "why", now); handled || err != nil || out != nil {
					t.Errorf("repeated %s: %v %v %v", answer, out, handled, err)
				}
			}
			if !slices.Equal(emitted, tt.emits) || w.Order.Status != tt.order || w.Saga.Status != tt.saga || w.Saga.Step != Done || w.Saga.NextCheckAt != nil {
				t.Errorf("emitted %v, order %s, saga %+v", emitted, w.Order.Status, w.Saga)
			}
		})
	}
}

// Whatever arrives in whatever order, an order is confirmed only after stock
// was reserved, payment succeeded and the stock was confirmed.
func TestSagaNeverConfirmsOutOfOrder(t *testing.T) {
	answers := []string{events.InventoryReserved, events.InventoryReservationFailed, events.InventoryConfirmed, events.InventoryConfirmationFailed,
		events.InventoryReleased, events.PaymentSucceeded, events.PaymentFailed, events.PaymentRefunded}
	const depth = 5
	total := 1
	for range depth {
		total *= len(answers)
	}
	for n := range total {
		w, _ := begin(t)
		var applied []string
		for i, k := 0, n; i < depth; i, k = i+1, k/len(answers) {
			answer := answers[k%len(answers)]
			_, handled, err := w.Handle(answer, "", now)
			if err != nil {
				t.Fatalf("%v then %s: %v", applied, answer, err)
			}
			if handled {
				applied = append(applied, answer)
			}
		}
		if w.Order.Status == Confirmed && !slices.Equal(applied, []string{events.InventoryReserved, events.PaymentSucceeded, events.InventoryConfirmed}) {
			t.Fatalf("confirmed after %v", applied)
		}
		if (w.Saga.Step == Done) != w.Order.Status.Final() {
			t.Fatalf("saga %s but order %s", w.Saga.Step, w.Order.Status)
		}
	}
}

func TestCancel(t *testing.T) {
	w, _ := begin(t)
	out, err := w.Cancel(now)
	if err != nil || !slices.Equal(types(out), []string{events.OrderCancelled, events.InventoryReleaseRequested}) || w.Order.Status != Cancelled {
		t.Fatal(types(out), err)
	}
	if _, handled, _ := w.Handle(events.InventoryReserved, "", now); handled {
		t.Error("a late reservation revived a cancelled order")
	}
	out, handled, err := w.Handle(events.InventoryReleased, "", now)
	if err != nil || !handled || len(out) != 0 || w.Order.Status != Cancelled || w.Saga.Status != Aborted {
		t.Errorf("after release: %v %v %v %s", out, handled, err, w.Order.Status)
	}

	w, _ = begin(t)
	_, _, _ = w.Handle(events.InventoryReserved, "", now)
	if _, err := w.Cancel(now); !errors.Is(err, ErrNotCancellable) {
		t.Errorf("cancelled during payment: %v", err)
	}
}

func TestRetry(t *testing.T) {
	w, _ := begin(t)
	if out := w.Retry(now); out != nil {
		t.Errorf("retried before the deadline: %v", types(out))
	}
	at := now
	for i := range maxReservationRetries {
		at = *w.Saga.NextCheckAt
		if out := types(w.Retry(at)); !slices.Equal(out, []string{events.InventoryReservationRequested}) {
			t.Fatalf("retry %d emitted %v", i, out)
		}
	}
	if gap := w.Saga.NextCheckAt.Sub(at); gap != 32*time.Second {
		t.Errorf("gap %v, want exponential backoff", gap)
	}
	if out := types(w.Retry(*w.Saga.NextCheckAt)); !slices.Equal(out, []string{events.InventoryReleaseRequested}) || w.Saga.Status != Compensating {
		t.Errorf("gave up with %v", out)
	}

	// An unanswered payment is asked about for ever and never assumed failed.
	w, _ = begin(t)
	_, _, _ = w.Handle(events.InventoryReserved, "", now)
	for range 50 {
		if out := types(w.Retry(*w.Saga.NextCheckAt)); !slices.Equal(out, []string{events.PaymentRequested}) {
			t.Fatalf("emitted %v", out)
		}
	}
	if w.Order.Status != PaymentPending || w.Saga.NextCheckAt.Sub(w.Saga.UpdatedAt) != maxStepDelay {
		t.Errorf("order %s, next check in %v", w.Order.Status, w.Saga.NextCheckAt.Sub(w.Saga.UpdatedAt))
	}
}
