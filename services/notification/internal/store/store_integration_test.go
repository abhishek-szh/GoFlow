//go:build integration

package store

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/contracts/events"
	"goflow/pkg/messaging"
	"goflow/pkg/testkit"
	"goflow/services/notification/internal/domain"
	"goflow/services/notification/internal/provider"
)

type fixture struct {
	*Store
	db *mongo.Database
}

// flaky fails the first n sends.
type flaky struct {
	provider.Provider
	failures atomic.Int64
}

func (f *flaky) Send(ctx context.Context, n domain.Notification) error {
	if f.failures.Add(-1) >= 0 {
		return errors.New("smtp down")
	}
	return f.Provider.Send(ctx, n)
}

func setup(t *testing.T, failures int64) fixture {
	t.Helper()
	t.Parallel()
	ctx, db := testkit.Context(t), testkit.Mongo(t)
	outbox, err := messaging.NewOutbox(ctx, db, nil, testkit.Log(), "notification", "unused")
	if err != nil {
		t.Fatal(err)
	}
	email := &flaky{Provider: provider.NewLocalEmail(db)}
	email.failures.Store(failures)
	s, err := New(ctx, db, outbox, map[domain.Channel]provider.Provider{domain.Email: email, domain.InApp: provider.InApp{}}, time.Millisecond, testkit.Log())
	if err != nil {
		t.Fatal(err)
	}
	return fixture{s, db}
}

// receive handles an event as the consumer would: in a transaction.
func (f fixture) receive(t *testing.T, eventType string, payload any) error {
	t.Helper()
	env, err := events.Wrap(events.ForOrder(eventType, "o", payload), "order", "corr", "")
	if err != nil {
		t.Fatal(err)
	}
	return f.outbox.InTx(testkit.Context(t), func(ctx context.Context) error { return f.Handlers()[eventType](ctx, env) })
}

func (f fixture) created(t *testing.T, email string) {
	t.Helper()
	if err := f.receive(t, events.OrderCreated, events.OrderCreatedPayload{OrderID: "o", CustomerID: "c", CustomerEmail: email}); err != nil {
		t.Fatal(err)
	}
}

func (f fixture) deliverAll(t *testing.T) {
	t.Helper()
	testkit.Eventually(t, "nothing is pending", 10*time.Second, func() bool {
		if _, err := f.DeliverNext(testkit.Context(t)); err != nil {
			t.Fatal(err)
		}
		n, err := f.notifications.CountDocuments(testkit.Context(t), bson.M{"nextAttemptAt": bson.M{"$exists": true}})
		return err == nil && n == 0
	})
}

func (f fixture) byChannel(t *testing.T) map[domain.Channel]domain.Notification {
	t.Helper()
	all, err := f.List(testkit.Context(t), "c", "", 100)
	if err != nil {
		t.Fatal(err)
	}
	m := map[domain.Channel]domain.Notification{}
	for _, n := range all {
		m[n.Channel] = n
	}
	if len(m) != len(all) {
		t.Errorf("duplicate notifications: %+v", all)
	}
	return m
}

var outcome = events.OrderOutcomePayload{OrderID: "o", CustomerID: "c", TotalAmount: 1999, Currency: "EUR", Reason: "no stock"}

func TestEveryTriggerNotifiesOnBothChannels(t *testing.T) {
	for eventType, template := range domain.TemplateFor {
		t.Run(eventType, func(t *testing.T) {
			f := setup(t, 0)
			f.created(t, "a@b.co")
			if err := f.receive(t, eventType, outcome); err != nil {
				t.Fatal(err)
			}
			f.deliverAll(t)
			got := f.byChannel(t)
			for channel, by := range map[domain.Channel]string{domain.Email: "local-recorder", domain.InApp: "in-app"} {
				if n := got[channel]; n.Status != domain.Sent || n.TemplateID != template || n.Provider != by || n.Body == "" || n.AttemptCount != 1 {
					t.Errorf("%s: %+v", channel, n)
				}
			}
			if n, _ := f.db.Collection("recorded_emails").CountDocuments(testkit.Context(t), bson.M{"to": "a@b.co"}); n != 1 {
				t.Errorf("%d emails recorded", n)
			}
		})
	}
}

func TestSameOutcomeUnderANewEventIDNotifiesOnce(t *testing.T) {
	f := setup(t, 0)
	f.created(t, "a@b.co")
	for range 3 {
		if err := f.receive(t, events.OrderConfirmed, outcome); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.byChannel(t); len(got) != 2 {
		t.Errorf("got %+v", got)
	}
}

func TestRetriesUntilTheProviderRecovers(t *testing.T) {
	f := setup(t, 3)
	f.created(t, "a@b.co")
	if err := f.receive(t, events.OrderConfirmed, outcome); err != nil {
		t.Fatal(err)
	}
	f.deliverAll(t)
	if n := f.byChannel(t)[domain.Email]; n.Status != domain.Sent || n.AttemptCount != 4 {
		t.Errorf("got %+v", n)
	}
}

func TestGivesUpAfterTooManyFailures(t *testing.T) {
	f := setup(t, 1000)
	f.created(t, "a@b.co")
	if err := f.receive(t, events.OrderConfirmed, outcome); err != nil {
		t.Fatal(err)
	}
	f.deliverAll(t)
	got := f.byChannel(t)
	if n := got[domain.Email]; n.Status != domain.Failed || n.AttemptCount != maxAttempts || n.LastError != "smtp down" {
		t.Errorf("email: %+v", n)
	}
	if got[domain.InApp].Status != domain.Sent {
		t.Error("one broken channel stopped the other")
	}
	if evs := testkit.EventTypes(t, f.db); !slices.Contains(evs, events.NotificationFailed) || !slices.Contains(evs, events.NotificationSent) {
		t.Errorf("events %v", evs)
	}
}

func TestInvalidDestination(t *testing.T) {
	f := setup(t, 0)
	f.created(t, "not an address")
	if err := f.receive(t, events.OrderConfirmed, outcome); err != nil {
		t.Fatal(err)
	}
	f.deliverAll(t)
	if n := f.byChannel(t)[domain.Email]; n.Status != domain.Failed || n.AttemptCount != 1 {
		t.Errorf("got %+v", n)
	}
}

func TestPaymentOvertakingOrderCreatedWaitsForTheAddress(t *testing.T) {
	f := setup(t, 0)
	ctx := testkit.Context(t)
	payment := events.PaymentPayload{OrderID: "o", PaymentID: "p", CustomerID: "c", Amount: 5, Currency: "EUR"}
	if err := f.receive(t, events.PaymentSucceeded, payment); err != nil {
		t.Fatal(err)
	}
	for range 5 * maxAttempts { // waiting does not use up attempts
		if _, err := f.DeliverNext(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(6 * time.Millisecond)
	}
	if got := f.byChannel(t); got[domain.Email].Status != domain.Pending || got[domain.InApp].Status != domain.Sent {
		t.Fatalf("before the address is known: %+v", got)
	}
	f.created(t, "a@b.co")
	f.deliverAll(t)
	if n := f.byChannel(t)[domain.Email]; n.Status != domain.Sent || n.AttemptCount != 1 || n.Destination != "a@b.co" {
		t.Errorf("got %+v", n)
	}
}

func TestUnknownRecipientIsGivenUpEventually(t *testing.T) {
	f := setup(t, 0)
	if err := f.receive(t, events.OrderConfirmed, outcome); err != nil {
		t.Fatal(err)
	}
	if _, err := f.notifications.UpdateMany(testkit.Context(t), bson.M{}, bson.M{"$set": bson.M{"createdAt": time.Now().Add(-recipientWait)}}); err != nil {
		t.Fatal(err)
	}
	f.deliverAll(t)
	if n := f.byChannel(t)[domain.Email]; n.Status != domain.Failed {
		t.Errorf("got %+v", n)
	}
}

func TestDeliveryResumesAfterACrash(t *testing.T) {
	f := setup(t, 0)
	ctx := testkit.Context(t)
	f.created(t, "a@b.co")
	if err := f.receive(t, events.OrderConfirmed, outcome); err != nil {
		t.Fatal(err)
	}
	// Claimed by a process that died; its lease has run out.
	if _, err := f.notifications.UpdateMany(ctx, bson.M{}, bson.M{"$set": bson.M{"status": domain.Processing, "attemptCount": 1, "nextAttemptAt": time.Now()}}); err != nil {
		t.Fatal(err)
	}
	f.deliverAll(t)
	for channel, n := range f.byChannel(t) {
		if n.Status != domain.Sent || n.AttemptCount != 2 {
			t.Errorf("%s: %+v", channel, n)
		}
	}
}
