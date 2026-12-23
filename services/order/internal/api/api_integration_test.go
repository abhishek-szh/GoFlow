//go:build integration

package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/contracts/events"
	"goflow/pkg/auth"
	"goflow/pkg/cache"
	"goflow/pkg/httpx"
	"goflow/pkg/messaging"
	"goflow/pkg/testkit"
	"goflow/services/order/internal/app"
	"goflow/services/order/internal/domain"
	"goflow/services/order/internal/store"
)

type prices struct {
	values map[string]domain.Price
	down   atomic.Bool
}

func (p *prices) Prices(context.Context, []string) (map[string]domain.Price, error) {
	if p.down.Load() {
		return nil, errors.New("down")
	}
	return p.values, nil
}

type fixture struct {
	db      *mongo.Database
	outbox  *messaging.Outbox
	orders  *app.Service
	catalog *prices
	handler http.Handler
	signer  *auth.Signer
}

func setup(t *testing.T) *fixture {
	t.Helper()
	t.Parallel()
	ctx := testkit.Context(t)
	f := &fixture{db: testkit.Mongo(t), catalog: &prices{values: map[string]domain.Price{"a": {Amount: 1999, Currency: "EUR"}, "b": {Amount: 500, Currency: "EUR"}}}}
	var err error
	if f.outbox, err = messaging.NewOutbox(ctx, f.db, nil, testkit.Log(), "order", "unused"); err != nil {
		t.Fatal(err)
	}
	redis := cache.NewClient("localhost:6379", testkit.Env(t, "REDIS_PASSWORD"))
	t.Cleanup(func() { _ = redis.Close() })
	repo, err := store.New(ctx, f.db, f.outbox, redis, testkit.Log())
	if err != nil {
		t.Fatal(err)
	}
	f.orders = app.New(repo, f.catalog, time.Minute, testkit.Log())
	if f.signer, err = auth.NewSigner("gateway", base64.StdEncoding.EncodeToString(make([]byte, 32))); err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier("gateway=" + f.signer.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	Register(mux, verifier, f.orders)
	f.handler = httpx.Middleware(testkit.Log(), mux)
	return f
}

func (f *fixture) call(t *testing.T, user, method, path, key, body string) (int, http.Header, domain.Order) {
	t.Helper()
	w := f.raw(t, user, method, path, key, body)
	var o domain.Order
	_ = json.Unmarshal(w.Body.Bytes(), &o)
	return w.Code, w.Header(), o
}

func (f *fixture) raw(t *testing.T, user, method, path, key, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if user != "" {
		role := auth.Customer
		if user == "admin" {
			role = auth.Admin
		}
		token, err := f.signer.Sign(auth.Principal{ID: user, Email: user + "@b.co", Role: role}, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	return w
}

const oneItem = `{"items":[{"productId":"a","quantity":2}]}`

func (f *fixture) place(t *testing.T, user, key string) domain.Order {
	t.Helper()
	status, _, o := f.call(t, user, "POST", "/api/v1/orders", key, oneItem)
	if status != http.StatusCreated {
		t.Fatalf("status %d", status)
	}
	return o
}

func (f *fixture) answer(t *testing.T, order, eventType, reason string) {
	t.Helper()
	env, err := events.Wrap(events.ForOrder(eventType, order, events.OrderReferencePayload{OrderID: order, Reason: reason}), "inventory", "corr", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.outbox.InTx(testkit.Context(t), func(ctx context.Context) error { return f.orders.HandleAnswer(ctx, env) }); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) count(t *testing.T, collection string) int64 {
	t.Helper()
	n, err := f.db.Collection(collection).CountDocuments(testkit.Context(t), bson.M{})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCreateAndRead(t *testing.T) {
	f := setup(t)
	status, header, o := f.call(t, "alice", "POST", "/api/v1/orders", "k1", `{"items":[{"productId":"a","quantity":2},{"productId":"b","quantity":1}]}`)
	if status != 201 || o.TotalAmount != 4498 || o.CustomerID != "alice" || o.Status != domain.Pending || header.Get("Location") != "/api/v1/orders/"+o.ID {
		t.Fatalf("%d %+v", status, o)
	}
	for user, want := range map[string]int{"alice": 200, "admin": 200, "bob": 404, "": 401} {
		if status, _, _ := f.call(t, user, "GET", "/api/v1/orders/"+o.ID, "", ""); status != want {
			t.Errorf("%q reads the order: %d, want %d", user, status, want)
		}
	}
	if status, _, _ := f.call(t, "bob", "POST", "/api/v1/orders/"+o.ID+"/cancel", "", ""); status != 404 {
		t.Errorf("bob cancels alice's order: %d", status)
	}
	if got := testkit.EventTypes(t, f.db); !slices.Equal(got, []string{events.OrderCreated, events.InventoryReservationRequested}) {
		t.Errorf("events %v", got)
	}
}

func TestInvalidRequests(t *testing.T) {
	f := setup(t)
	for name, tt := range map[string]struct {
		key, body string
		want      int
	}{
		"no key": {"", oneItem, 400}, "bad key": {"with space", oneItem, 400}, "no json": {"k", "nope", 400}, "client sets the price": {"k", `{"items":[{"productId":"a","quantity":1,"unitPrice":1}]}`, 400},
		"no items": {"k", `{"items":[]}`, 422}, "negative": {"k", `{"items":[{"productId":"a","quantity":-1}]}`, 422}, "unknown product": {"k", `{"items":[{"productId":"x","quantity":1}]}`, 422},
	} {
		if status, _, _ := f.call(t, "alice", "POST", "/api/v1/orders", tt.key, tt.body); status != tt.want {
			t.Errorf("%s: %d, want %d", name, status, tt.want)
		}
	}
	f.catalog.down.Store(true)
	if status, _, _ := f.call(t, "alice", "POST", "/api/v1/orders", "k", oneItem); status != 503 {
		t.Errorf("catalogue down: %d", status)
	}
	if n := f.count(t, "orders") + f.count(t, "idempotency_keys"); n != 0 {
		t.Errorf("%d documents left behind", n)
	}
}

func TestIdempotency(t *testing.T) {
	f := setup(t)
	first := f.place(t, "alice", "k")
	f.catalog.down.Store(true) // a replay needs nothing but the database
	status, header, again := f.call(t, "alice", "POST", "/api/v1/orders", "k", oneItem)
	if status != 200 || again.ID != first.ID || header.Get("Idempotency-Replayed") != "true" {
		t.Errorf("replay: %d %s", status, again.ID)
	}
	f.catalog.down.Store(false)
	if status, _, _ := f.call(t, "alice", "POST", "/api/v1/orders", "k", `{"items":[{"productId":"a","quantity":3}]}`); status != 409 {
		t.Errorf("same key, other order: %d", status)
	}
	if other := f.place(t, "bob", "k"); other.ID == first.ID {
		t.Error("bob got alice's order")
	}
}

func TestConcurrentDuplicatesCreateOneOrder(t *testing.T) {
	f := setup(t)
	var ids [30]string
	testkit.Together(len(ids), func(i int) {
		status, _, o := f.call(t, "alice", "POST", "/api/v1/orders", "k", oneItem)
		if status != 200 && status != 201 {
			t.Errorf("status %d", status)
		}
		ids[i] = o.ID
	})
	for _, id := range ids {
		if id == "" || id != ids[0] {
			t.Fatalf("different answers: %v", ids)
		}
	}
	if f.count(t, "orders") != 1 || f.count(t, "sagas") != 1 || f.count(t, "outbox") != 2 {
		t.Errorf("%d orders, %d sagas, %d events", f.count(t, "orders"), f.count(t, "sagas"), f.count(t, "outbox"))
	}
}

func TestPagingIsStable(t *testing.T) {
	f := setup(t)
	var want []string
	for i := range 7 {
		want = append(want, f.place(t, "alice", fmt.Sprint("k", i)).ID)
		f.place(t, "bob", fmt.Sprint("k", i))
	}
	slices.Reverse(want)
	var got []string
	for cursor, page := "", 0; page == 0 || cursor != ""; page++ {
		w := f.raw(t, "alice", "GET", "/api/v1/orders?limit=3&cursor="+cursor, "", "")
		var p httpx.Page[domain.Order]
		if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil || len(p.Items) > 3 {
			t.Fatal(len(p.Items), err)
		}
		for _, o := range p.Items {
			got = append(got, o.ID)
		}
		if cursor = p.NextCursor; page == 0 {
			f.place(t, "alice", "newer") // must not shift later pages
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestSagaThroughTheDatabase(t *testing.T) {
	f := setup(t)
	o := f.place(t, "alice", "k")
	for _, eventType := range []string{events.InventoryReserved, events.PaymentSucceeded, events.InventoryConfirmed, events.InventoryConfirmed} {
		f.answer(t, o.ID, eventType, "")
	}
	_, _, got := f.call(t, "alice", "GET", "/api/v1/orders/"+o.ID, "", "")
	if got.Status != domain.Confirmed || len(got.History) != 4 || got.Version != 3 {
		t.Errorf("got %+v", got)
	}
	want := []string{events.OrderCreated, events.InventoryReservationRequested, events.PaymentRequested, events.InventoryConfirmationRequested, events.OrderConfirmed}
	if evs := testkit.EventTypes(t, f.db); !slices.Equal(evs, want) {
		t.Errorf("events %v", evs)
	}
	f.answer(t, "unknown-order", events.PaymentSucceeded, "") // ignored, not an error
}

func TestConcurrentAnswersAdvanceOnce(t *testing.T) {
	f := setup(t)
	o := f.place(t, "alice", "k")
	testkit.Together(10, func(int) { f.answer(t, o.ID, events.InventoryReserved, "") })
	if evs := testkit.EventTypes(t, f.db); len(evs) != 3 {
		t.Errorf("events %v", evs)
	}
}

func TestCancelRacingReservation(t *testing.T) {
	f := setup(t)
	for i := range 10 {
		o := f.place(t, "alice", fmt.Sprint("k", i))
		var status int
		testkit.Together(2, func(k int) {
			if k == 0 {
				status, _, _ = f.call(t, "alice", "POST", "/api/v1/orders/"+o.ID+"/cancel", "", "")
			} else {
				f.answer(t, o.ID, events.InventoryReserved, "")
			}
		})
		_, _, got := f.call(t, "alice", "GET", "/api/v1/orders/"+o.ID, "", "")
		want := map[int]domain.Status{200: domain.Cancelled, 409: domain.PaymentPending}[status]
		if got.Status != want {
			t.Errorf("cancel answered %d but the order is %s", status, got.Status)
		}
	}
}

func TestRecoveryAsksAgain(t *testing.T) {
	f := setup(t)
	ctx := testkit.Context(t)
	o := f.place(t, "alice", "k")
	f.answer(t, o.ID, events.InventoryReserved, "")
	if _, err := f.db.Collection("sagas").UpdateOne(ctx, bson.M{"orderId": o.ID}, bson.M{"$set": bson.M{"nextCheckAt": time.Now()}}); err != nil {
		t.Fatal(err)
	}
	testkit.Together(5, func(int) { // several instances recover at once
		if _, err := f.orders.Recover(ctx); err != nil {
			t.Error(err)
		}
	})
	evs := testkit.EventTypes(t, f.db)
	if n := len(slices.DeleteFunc(evs, func(e string) bool { return e != events.PaymentRequested })); n != 2 {
		t.Errorf("payment requested %d times, want 2", n)
	}
	var saga domain.Saga
	if err := f.db.Collection("sagas").FindOne(ctx, bson.M{"orderId": o.ID}).Decode(&saga); err != nil || saga.RetryCount != 1 || saga.Step != domain.ProcessingPayment {
		t.Errorf("saga %+v, %v", saga, err)
	}
}
