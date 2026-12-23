//go:build integration

package store

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/contracts/events"
	"goflow/pkg/messaging"
	"goflow/pkg/testkit"
	"goflow/services/payment/internal/domain"
	"goflow/services/payment/internal/provider"
)

type fixture struct {
	*Store
	db *mongo.Database
}

func setup(t *testing.T) fixture {
	t.Helper()
	t.Parallel()
	ctx, db := testkit.Context(t), testkit.Mongo(t)
	outbox, err := messaging.NewOutbox(ctx, db, nil, testkit.Log(), "payment", "unused")
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(ctx, db, outbox, provider.NewSimulator(db, provider.ByAmount), 300*time.Millisecond, testkit.Log())
	if err != nil {
		t.Fatal(err)
	}
	return fixture{s, db}
}

func request(order string, amount int64) domain.Request {
	return domain.Request{OrderID: order, CustomerID: "c", Amount: amount, Currency: "EUR", IdempotencyKey: "order:" + order}
}

func (f fixture) request(t *testing.T, amount int64) {
	t.Helper()
	if _, _, err := f.Request(testkit.Context(t), request("o", amount)); err != nil {
		t.Fatal(err)
	}
}

// run starts the workers and returns a function that stops them.
func (f fixture) run(t *testing.T) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = f.Run(ctx); close(done) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func (f fixture) await(t *testing.T, want domain.Status) domain.Payment {
	t.Helper()
	var p domain.Payment
	testkit.Eventually(t, "the payment is "+string(want), 15*time.Second, func() bool {
		var err error
		p, err = f.ByOrder(testkit.Context(t), "o")
		return err == nil && p.Status == want && p.NextAttemptAt == nil
	})
	return p
}

func (f fixture) captures(t *testing.T) int {
	t.Helper()
	cursor, err := f.db.Collection("simulated_provider").Find(testkit.Context(t), bson.M{})
	if err != nil {
		t.Fatal(err)
	}
	var books []struct{ Captures int }
	if err := cursor.All(testkit.Context(t), &books); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, b := range books {
		n += b.Captures
	}
	return n
}

func TestScenarios(t *testing.T) {
	for name, tt := range map[string]struct {
		amount   int64
		want     domain.Status
		event    string
		captures int
		attempts int
	}{
		"success":     {1000, domain.Succeeded, events.PaymentSucceeded, 1, 1},
		"decline":     {1001, domain.Failed, events.PaymentFailed, 0, 1},
		"unavailable": {1002, domain.Succeeded, events.PaymentSucceeded, 1, 3},
		"timeout":     {1003, domain.Succeeded, events.PaymentSucceeded, 1, 2},
		"ambiguous":   {1004, domain.Succeeded, events.PaymentSucceeded, 1, 3},
	} {
		t.Run(name, func(t *testing.T) {
			f := setup(t)
			f.request(t, tt.amount)
			f.run(t)
			p := f.await(t, tt.want)
			if n := f.captures(t); n != tt.captures || p.Attempts != tt.attempts {
				t.Errorf("%d charges in %d attempts, want %d in %d", n, p.Attempts, tt.captures, tt.attempts)
			}
			if got := testkit.EventTypes(t, f.db); !slices.Equal(got, []string{tt.event}) {
				t.Errorf("events %v", got)
			}
		})
	}
}

func TestDuplicateRequestsChargeOnce(t *testing.T) {
	f := setup(t)
	ctx := testkit.Context(t)
	f.run(t)
	testkit.Together(20, func(int) {
		if _, _, err := f.Request(ctx, request("o", 1000)); err != nil && !mongo.IsDuplicateKeyError(err) {
			t.Error(err)
		}
	})
	f.await(t, domain.Succeeded)
	before := len(testkit.EventTypes(t, f.db))
	f.request(t, 1000) // the saga asks again: same answer, no new charge
	if got := testkit.EventTypes(t, f.db); len(got) != before+1 || got[before] != events.PaymentSucceeded {
		t.Errorf("events %v", got)
	}
	if n := f.captures(t); n != 1 {
		t.Errorf("charged %d times", n)
	}
	if _, _, err := f.Request(ctx, request("o", 2000)); !errors.Is(err, domain.ErrConflict) {
		t.Errorf("a different amount for the same order: %v", err)
	}
}

// The process dies after the provider has taken the money but before that is
// recorded. The next instance must find out instead of charging again.
func TestCrashAfterCharge(t *testing.T) {
	f := setup(t)
	ctx := testkit.Context(t)
	f.request(t, 1000)
	p, err := f.ByOrder(ctx, "o")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.payments.UpdateByID(ctx, p.ID, bson.M{"$inc": bson.M{"attempts": 1}}); err != nil { // claimed
		t.Fatal(err)
	}
	if _, err := f.provider.Authorize(ctx, p.ID, p.Amount, p.Currency); err != nil {
		t.Fatal(err)
	}
	if _, err := f.provider.Capture(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	f.run(t) // the lease has run out
	f.await(t, domain.Succeeded)
	var book struct{ Authorizations, Captures int }
	if err := f.db.Collection("simulated_provider").FindOne(ctx, bson.M{"_id": p.ID}).Decode(&book); err != nil || book.Authorizations != 1 || book.Captures != 1 {
		t.Errorf("books %+v, %v", book, err)
	}
}

func TestAClaimedPaymentIsNotClaimedTwice(t *testing.T) {
	f := setup(t)
	ctx := testkit.Context(t)
	f.request(t, 1003) // the first attempt hangs until the timeout
	testkit.Together(8, func(int) {
		if _, err := f.SettleNext(ctx); err != nil {
			t.Error(err)
		}
	})
	if p, err := f.ByOrder(ctx, "o"); err != nil || p.Attempts != 1 || p.Status != domain.Pending {
		t.Errorf("got %+v, %v", p, err)
	}
}

func TestRefund(t *testing.T) {
	f := setup(t)
	ctx := testkit.Context(t)
	f.request(t, 1000)
	f.run(t)
	f.await(t, domain.Succeeded)
	for range 3 {
		if err := f.RequestRefund(ctx, "o"); err != nil {
			t.Fatal(err)
		}
	}
	f.await(t, domain.Refunded)
	if err := f.RequestRefund(ctx, "o"); err != nil {
		t.Fatal(err)
	}
	got := testkit.EventTypes(t, f.db)
	if got[0] != events.PaymentSucceeded || got[len(got)-1] != events.PaymentRefunded || slices.Contains(got[1:], events.PaymentSucceeded) {
		t.Errorf("events %v", got)
	}
	if err := f.RequestRefund(ctx, "unknown"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("refund of nothing: %v", err)
	}
}

func TestInvalidRequests(t *testing.T) {
	f := setup(t)
	for name, change := range map[string]func(*domain.Request){
		"no order": func(r *domain.Request) { r.OrderID = "" }, "zero": func(r *domain.Request) { r.Amount = 0 },
		"negative": func(r *domain.Request) { r.Amount = -5 }, "currency": func(r *domain.Request) { r.Currency = "euro" },
		"no key": func(r *domain.Request) { r.IdempotencyKey = "" },
	} {
		r := request("o", 100)
		change(&r)
		if _, _, err := f.Request(testkit.Context(t), r); !errors.Is(err, domain.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
