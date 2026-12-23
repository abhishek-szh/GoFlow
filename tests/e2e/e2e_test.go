//go:build e2e

// Package e2e tests the whole platform through its public API.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"
	"github.com/getkin/kin-openapi/routers/gorillamux"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"

	"goflow/contracts/events"
	"goflow/pkg/testkit"
)

const wait = 20 * time.Second

var signIn struct {
	sync.Once
	admin, alice, bob testkit.Client
}

func clients(t *testing.T) (admin, alice, bob testkit.Client) {
	signIn.Do(func() {
		signIn.admin = testkit.Login(t, testkit.Env(t, "ADMIN_EMAIL"), testkit.Env(t, "ADMIN_PASSWORD"))
		signIn.alice, signIn.bob = testkit.NewCustomer(t), testkit.NewCustomer(t)
	})
	return signIn.admin, signIn.alice, signIn.bob
}

// TestMain checks every answer the tests get against the OpenAPI document.
func TestMain(m *testing.M) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../contracts/openapi/goflow.v1.yaml")
	if err == nil {
		err = doc.Validate(context.Background())
	}
	var router routers.Router
	if err == nil {
		router, err = gorillamux.NewRouter(doc)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "openapi:", err)
		os.Exit(1)
	}
	var mu sync.Mutex
	violations, checked := map[string]bool{}, map[string]bool{}
	testkit.Observe = func(req *http.Request, r testkit.Response) {
		mu.Lock()
		defer mu.Unlock()
		route, params, err := router.FindRoute(req)
		if err != nil {
			if r.Status != 404 {
				violations[req.Method+" "+req.URL.Path+" is not documented"] = true
			}
			return
		}
		name := req.Method + " " + route.Path
		checked[name] = true
		err = openapi3filter.ValidateResponse(context.Background(), &openapi3filter.ResponseValidationInput{
			RequestValidationInput: &openapi3filter.RequestValidationInput{Request: req, PathParams: params, Route: route},
			Status:                 r.Status, Header: r.Header, Body: io.NopCloser(bytes.NewReader(r.Body)),
			Options: &openapi3filter.Options{IncludeResponseStatus: true},
		})
		if err != nil {
			violations[fmt.Sprintf("%s answered %d: %v", name, r.Status, err)] = true
		}
	}
	code := m.Run()
	for path, item := range doc.Paths.Map() {
		for method := range item.Operations() {
			if !checked[method+" "+path] {
				violations[method+" "+path+" is documented but was never tested"] = true
			}
		}
	}
	for v := range violations {
		fmt.Fprintln(os.Stderr, "openapi:", v)
		code = 1
	}
	os.Exit(code)
}

func history(o testkit.Order) (s []string) {
	for _, h := range o.History {
		s = append(s, h.Status)
	}
	return s
}

type notification struct{ OrderID, TemplateID, Channel, Status, Provider string }

func notifications(t *testing.T, c testkit.Client, order string) (out []string) {
	t.Helper()
	var page struct{ Items []notification }
	c.Must(t, 200, &page, "GET", "/api/v1/notifications?limit=100", nil)
	for _, n := range page.Items {
		if n.OrderID == order {
			out = append(out, n.TemplateID+"/"+n.Channel+"/"+n.Status)
		}
	}
	slices.Sort(out)
	return out
}

func awaitNotifications(t *testing.T, c testkit.Client, order string, templates ...string) {
	t.Helper()
	var want, got []string
	for _, template := range templates {
		want = append(want, template+"/EMAIL/SENT", template+"/IN_APP/SENT")
	}
	slices.Sort(want)
	defer func() {
		if t.Failed() {
			t.Logf("notifications %v, want %v", got, want)
		}
	}()
	testkit.Eventually(t, "the customer is notified", wait, func() bool {
		time.Sleep(300 * time.Millisecond) // stay below the rate limit
		got = notifications(t, c, order)
		return slices.Equal(got, want)
	})
}

func TestSuccessfulOrder(t *testing.T) {
	t.Parallel()
	root, alice, _ := clients(t)
	product := testkit.NewProduct(t, root, 1000, 5)
	o := alice.Place(t, product, 2)
	o = alice.AwaitOrder(t, o.ID, "CONFIRMED", wait)
	if got := history(o); !slices.Equal(got, []string{"PENDING", "INVENTORY_RESERVED", "PAYMENT_PENDING", "CONFIRMED"}) || o.TotalAmount != 2000 {
		t.Errorf("history %v, total %d", got, o.TotalAmount)
	}
	testkit.AwaitStock(t, product, testkit.Stock{AvailableQuantity: 3}, wait)
	var p struct {
		Status string
		Amount int64
	}
	if alice.Must(t, 200, &p, "GET", "/api/v1/payments/order/"+o.ID, nil); p.Status != "SUCCEEDED" || p.Amount != 2000 {
		t.Errorf("payment %+v", p)
	}
	awaitNotifications(t, alice, o.ID, "order_confirmed", "payment_succeeded")
	testkit.CheckConsistency(t, []string{o.ID})
}

func TestInsufficientInventory(t *testing.T) {
	t.Parallel()
	root, alice, _ := clients(t)
	product := testkit.NewProduct(t, root, 1000, 1)
	o := alice.Place(t, product, 2)
	alice.AwaitOrder(t, o.ID, "REJECTED", wait)
	alice.Must(t, 404, nil, "GET", "/api/v1/payments/order/"+o.ID, nil) // never charged
	testkit.AwaitStock(t, product, testkit.Stock{AvailableQuantity: 1}, wait)
	awaitNotifications(t, alice, o.ID, "order_rejected")
}

func TestPaymentScenarios(t *testing.T) {
	for name, tt := range map[string]struct {
		price     int64
		status    string
		available int64
	}{
		"declined": {1001, "FAILED", 5}, "temporarily unavailable": {1002, "CONFIRMED", 4},
		"timeout": {1003, "CONFIRMED", 4}, "ambiguous result": {1004, "CONFIRMED", 4},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root, alice, _ := clients(t)
			product := testkit.NewProduct(t, root, tt.price, 5)
			o := alice.Place(t, product, 1)
			alice.AwaitOrder(t, o.ID, tt.status, 30*time.Second)
			testkit.AwaitStock(t, product, testkit.Stock{AvailableQuantity: tt.available}, wait)
			testkit.CheckConsistency(t, []string{o.ID})
			if tt.status == "FAILED" {
				awaitNotifications(t, alice, o.ID, "order_failed", "payment_failed")
				return
			}
			var book struct{ Captures int }
			var p struct{ PaymentID string }
			alice.Must(t, 200, &p, "GET", "/api/v1/payments/order/"+o.ID, nil)
			if err := testkit.Databases(t)("payment").Collection("simulated_provider").FindOne(testkit.Context(t), bson.M{"_id": p.PaymentID}).Decode(&book); err != nil || book.Captures != 1 {
				t.Errorf("charged %d times (%v)", book.Captures, err)
			}
		})
	}
}

func TestDuplicateSubmission(t *testing.T) {
	t.Parallel()
	root, _, bob := clients(t)
	product, key := testkit.NewProduct(t, root, 1000, 50), uuid.NewString()
	var ids [10]string
	testkit.Together(len(ids), func(i int) {
		r, err := bob.Do("POST", "/api/v1/orders", testkit.OrderBody(product, 1), "Idempotency-Key", key)
		var o testkit.Order
		if err != nil || (r.Status != 200 && r.Status != 201) || json.Unmarshal(r.Body, &o) != nil {
			t.Errorf("%d %s %v", r.Status, r.Body, err)
		}
		ids[i] = o.ID
	})
	if len(slices.Compact(ids[:])) != 1 {
		t.Fatalf("several orders: %v", ids)
	}
	bob.AwaitOrder(t, ids[0], "CONFIRMED", wait)
	testkit.AwaitStock(t, product, testkit.Stock{AvailableQuantity: 49}, wait)
	bob.Must(t, 409, nil, "POST", "/api/v1/orders", testkit.OrderBody(product, 2), "Idempotency-Key", key)
}

func TestManyCustomersCompeteForLimitedStock(t *testing.T) {
	t.Parallel()
	root, alice, bob := clients(t)
	const stock, orders = 10, 80
	product := testkit.NewProduct(t, root, 1000, stock)
	ids := make([]string, orders)
	testkit.Together(orders, func(i int) {
		c := []testkit.Client{alice, bob}[i%2]
		r, err := c.Do("POST", "/api/v1/orders", testkit.OrderBody(product, 1), "Idempotency-Key", uuid.NewString())
		var o testkit.Order
		if err != nil || r.Status != 201 || json.Unmarshal(r.Body, &o) != nil {
			t.Errorf("%d %s %v", r.Status, r.Body, err)
		}
		ids[i] = o.ID
	})
	if t.Failed() {
		return
	}
	database := testkit.Databases(t)
	count := func(status string) int64 {
		n, err := database("order").Collection("orders").CountDocuments(testkit.Context(t), bson.M{"_id": bson.M{"$in": ids}, "status": status})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	testkit.Eventually(t, "every order is settled", 40*time.Second, func() bool { return count("CONFIRMED")+count("REJECTED") == orders })
	if n := count("CONFIRMED"); n != stock {
		t.Errorf("%d orders confirmed for %d units", n, stock)
	}
	testkit.AwaitStock(t, product, testkit.Stock{}, wait)
	testkit.CheckConsistency(t, ids)
}

func TestCancelledOrderReturnsStock(t *testing.T) {
	t.Parallel()
	root, alice, _ := clients(t)
	product := testkit.NewProduct(t, root, 1000, 100)
	// The cancellation races the saga, so either outcome is right; both must be clean.
	var ids []string
	for range 5 {
		o := alice.Place(t, product, 1)
		r, err := alice.Do("POST", "/api/v1/orders/"+o.ID+"/cancel", nil)
		if err != nil {
			t.Fatal(err)
		}
		want := map[int]string{200: "CANCELLED", 409: "CONFIRMED"}[r.Status]
		alice.AwaitOrder(t, o.ID, want, wait)
		ids = append(ids, o.ID)
	}
	sagas := testkit.Databases(t)("order").Collection("sagas")
	testkit.Eventually(t, "all stock is released", wait, func() bool {
		n, err := sagas.CountDocuments(testkit.Context(t), bson.M{"orderId": bson.M{"$in": ids}, "step": "DONE"})
		return err == nil && n == int64(len(ids))
	})
	testkit.CheckConsistency(t, ids)
}

func TestAccessControl(t *testing.T) {
	t.Parallel()
	root, alice, bob := clients(t)
	product := testkit.NewProduct(t, root, 1000, 5)
	o := alice.Place(t, product, 1)
	alice.AwaitOrder(t, o.ID, "CONFIRMED", wait)
	for _, path := range []string{"/api/v1/orders/" + o.ID, "/api/v1/payments/order/" + o.ID} {
		bob.Must(t, 404, nil, "GET", path, nil)
		root.Must(t, 200, nil, "GET", path, nil)
		testkit.Client{}.Must(t, 401, nil, "GET", path, nil)
		testkit.Client{Token: "x.y.z"}.Must(t, 401, nil, "GET", path, nil)
	}
	bob.Must(t, 404, nil, "POST", "/api/v1/orders/"+o.ID+"/cancel", nil)
	alice.Must(t, 403, nil, "POST", "/api/v1/inventory/products", map[string]any{})
	alice.Must(t, 403, nil, "POST", "/api/v1/payments", map[string]any{})
	testkit.Client{}.Must(t, 404, nil, "GET", "/internal/v1/prices?ids="+product, nil)
	if got := notifications(t, bob, o.ID); len(got) != 0 {
		t.Errorf("bob sees alice's notifications: %v", got)
	}
}

// Walks through the endpoints the other tests do not need.
func TestRemainingEndpoints(t *testing.T) {
	t.Parallel()
	root, alice, _ := clients(t)
	anonymous := testkit.Client{}
	anonymous.Must(t, 200, nil, "GET", "/health/live", nil)
	var ready struct{ Status string }
	if anonymous.Must(t, 200, &ready, "GET", "/health/ready", nil); ready.Status != "ok" {
		t.Errorf("gateway is %s", ready.Status)
	}

	product := testkit.NewProduct(t, root, 1000, 5)
	path := "/api/v1/inventory/products/" + product
	anonymous.Must(t, 200, nil, "GET", path, nil)
	anonymous.Must(t, 200, nil, "GET", "/api/v1/inventory/products?limit=5", nil)
	var p struct{ Price int64 }
	root.Must(t, 200, nil, "PUT", path, map[string]any{"name": "New", "sku": product, "price": 700, "currency": "EUR"})
	if anonymous.Must(t, 200, &p, "GET", path, nil); p.Price != 700 {
		t.Errorf("stale price %d after an update", p.Price)
	}
	if o := alice.Place(t, product, 1); o.TotalAmount != 700 {
		t.Errorf("ordered at the old price: %d", o.TotalAmount)
	}
	root.Must(t, 200, nil, "POST", "/api/v1/inventory/"+product+"/adjustments", map[string]any{"delta": 10}, "Idempotency-Key", uuid.NewString())

	var page struct {
		Items      []testkit.Order
		NextCursor string
	}
	if alice.Must(t, 200, &page, "GET", "/api/v1/orders?limit=1", nil); len(page.Items) != 1 {
		t.Errorf("page %+v", page)
	}
	alice.Must(t, 400, nil, "GET", "/api/v1/orders?limit=0", nil)

	for _, action := range []string{"release", "confirm"} {
		var r struct{ ReservationID, Status string }
		order := uuid.NewString()
		root.Must(t, 201, &r, "POST", "/api/v1/inventory/reservations", map[string]any{"orderId": order, "items": []any{map[string]any{"productId": product, "quantity": 1}}})
		root.Must(t, 200, nil, "GET", "/api/v1/inventory/reservations/"+r.ReservationID, nil)
		root.Must(t, 200, nil, "POST", "/api/v1/inventory/reservations/"+r.ReservationID+"/"+action, nil)
	}
	root.Must(t, 409, nil, "POST", "/api/v1/inventory/reservations", map[string]any{"orderId": uuid.NewString(), "items": []any{map[string]any{"productId": product, "quantity": 9999}}})

	var payment struct{ PaymentID string }
	root.Must(t, 202, &payment, "POST", "/api/v1/payments", map[string]any{"orderId": uuid.NewString(), "customerId": alice.ID, "amount": 500, "currency": "EUR"}, "Idempotency-Key", uuid.NewString())
	alice.Must(t, 200, nil, "GET", "/api/v1/payments/"+payment.PaymentID, nil)
}

func TestDuplicateAndPoisonEvents(t *testing.T) {
	t.Parallel()
	root, alice, _ := clients(t)
	product := testkit.NewProduct(t, root, 1000, 10)
	o := alice.Place(t, product, 1)
	alice.AwaitOrder(t, o.ID, "CONFIRMED", wait)
	awaitNotifications(t, alice, o.ID, "order_confirmed", "payment_succeeded")

	client, err := kgo.NewClient(kgo.SeedBrokers(testkit.Broker))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, database := testkit.Context(t), testkit.Databases(t)
	replay := 0
	for service, topic := range map[string]string{"order": events.OrderTopic, "inventory": events.InventoryTopic, "payment": events.PaymentTopic} {
		cursor, err := database(service).Collection("outbox").Find(ctx, bson.M{"key": o.ID})
		if err != nil {
			t.Fatal(err)
		}
		var sent []struct{ Value []byte }
		if err := cursor.All(ctx, &sent); err != nil {
			t.Fatal(err)
		}
		for _, s := range sent {
			replay++
			if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(o.ID), Value: s.Value}).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
	}
	// An event whose content makes no sense, followed by a normal order: the
	// first must not hold up the second.
	poison, err := events.Wrap(events.ForOrder(events.InventoryReservationRequested, o.ID, map[string]any{"orderId": o.ID, "items": []any{}}), "order", "corr", "")
	if err != nil {
		t.Fatal(err)
	}
	value, _ := json.Marshal(poison)
	if err := client.ProduceSync(ctx, &kgo.Record{Topic: events.OrderTopic, Key: []byte(o.ID), Value: value}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	next := alice.Place(t, product, 1)
	alice.AwaitOrder(t, next.ID, "CONFIRMED", wait)
	testkit.AwaitStock(t, product, testkit.Stock{AvailableQuantity: 8}, wait)
	testkit.CheckConsistency(t, []string{o.ID, next.ID})
	awaitNotifications(t, alice, o.ID, "order_confirmed", "payment_succeeded") // still one each
	t.Logf("%d events delivered twice without effect", replay)

	out, err := exec.CommandContext(ctx, "go", "run", "goflow/tools/cmd/dlq", "list").CombinedOutput()
	if err != nil || !strings.Contains(string(out), poison.EventID) {
		t.Errorf("the poison event is not in the dead-letter topic: %v\n%s", err, out)
	}
}

func TestTraceCoversTheWholeWorkflow(t *testing.T) {
	t.Parallel()
	root, alice, _ := clients(t)
	product := testkit.NewProduct(t, root, 1000, 5)
	traceID := strings.ReplaceAll(uuid.NewString(), "-", "")
	var o testkit.Order
	alice.Must(t, 201, &o, "POST", "/api/v1/orders", testkit.OrderBody(product, 1), "Idempotency-Key", uuid.NewString(),
		"traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	alice.AwaitOrder(t, o.ID, "CONFIRMED", wait)
	want := []string{"gateway", "inventory", "notification", "order", "payment"}
	var got []string
	testkit.Eventually(t, "all services appear in the trace", wait, func() bool {
		resp, err := http.Get("http://localhost:16686/api/traces/" + traceID)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		var body struct {
			Data []struct {
				Processes map[string]struct{ ServiceName string }
			}
		}
		if json.NewDecoder(resp.Body).Decode(&body) != nil || len(body.Data) == 0 {
			return false
		}
		got = nil
		for _, p := range body.Data[0].Processes {
			got = append(got, p.ServiceName)
		}
		slices.Sort(got)
		return slices.Equal(slices.Compact(got), want)
	})
}

func TestMetricsAreCollected(t *testing.T) {
	t.Parallel()
	root, alice, _ := clients(t)
	o := alice.Place(t, testkit.NewProduct(t, root, 1000, 5), 1)
	alice.AwaitOrder(t, o.ID, "CONFIRMED", wait)
	for _, query := range []string{
		`count(count by (service) (up{job="goflow"} == 1)) == 5`, `goflow_http_requests_total{service="gateway"}`, `goflow_orders_total{status="CONFIRMED"}`, `goflow_reservations_total{status="CONFIRMED"}`,
		`goflow_payments_total{status="SUCCEEDED"}`, `goflow_notifications_total{status="SENT"}`, `goflow_kafka_consumer_lag`, `goflow_outbox_pending`,
		`goflow_events_consumed_total{result="processed"}`, `goflow_cache_requests_total`, `goflow_rate_limit_total`, `redis_up == 1`,
	} {
		testkit.Eventually(t, fmt.Sprintf("Prometheus has %s", query), 30*time.Second, func() bool {
			resp, err := http.Get("http://localhost:9090/api/v1/query?query=" + url.QueryEscape(query))
			if err != nil {
				return false
			}
			defer func() { _ = resp.Body.Close() }()
			var body struct{ Data struct{ Result []any } }
			return json.NewDecoder(resp.Body).Decode(&body) == nil && len(body.Data.Result) > 0
		})
	}
}

// Signs the shared clients in first, because it uses up the budget of this address.
func TestZSignInIsRateLimited(t *testing.T) {
	clients(t)
	testkit.Client{}.Must(t, 401, nil, "POST", "/api/v1/auth/refresh", map[string]string{"refreshToken": "x"})
	testkit.Client{}.Must(t, 204, nil, "POST", "/api/v1/auth/logout", map[string]string{"refreshToken": "x"})
	for range 100 {
		r, err := testkit.Client{}.Do("POST", "/api/v1/auth/login", map[string]string{"email": "nobody@example.com", "password": "guess"})
		if err != nil {
			t.Fatal(err)
		}
		if r.Status == 429 {
			if r.Header.Get("Retry-After") == "" {
				t.Error("no Retry-After")
			}
			return
		}
		if r.Status != 401 {
			t.Fatalf("status %d", r.Status)
		}
	}
	t.Error("a hundred guesses were allowed")
}

// An event fails for good, the cause is fixed, and an operator replays it.
func TestDeadLetterReplay(t *testing.T) {
	t.Parallel()
	admin, alice, _ := clients(t)
	client, err := kgo.NewClient(kgo.SeedBrokers(testkit.Broker))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, order := testkit.Context(t), uuid.NewString()
	send := func(topic, producer string, e events.Event) string {
		env, err := events.Wrap(e, producer, "corr", "")
		if err != nil {
			t.Fatal(err)
		}
		value, _ := json.Marshal(env)
		if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(order), Value: value}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		return env.EventID
	}
	dlq := func(args ...string) (string, error) {
		out, err := exec.CommandContext(ctx, "go", append([]string{"run", "goflow/tools/cmd/dlq"}, args...)...).CombinedOutput()
		return string(out), err
	}
	// A refund for an order that has no payment yet.
	id := send(events.OrderTopic, "order", events.ForOrder(events.PaymentRefundRequested, order, events.OrderReferencePayload{OrderID: order}))
	testkit.Eventually(t, "the event is dead-lettered", 40*time.Second, func() bool { out, _ := dlq("list"); return strings.Contains(out, id) })

	await := func(want string) {
		t.Helper()
		testkit.Eventually(t, "the payment is "+want, wait, func() bool {
			time.Sleep(200 * time.Millisecond) // stay below the rate limit
			var p struct{ Status string }
			alice.Must(t, 200, &p, "GET", "/api/v1/payments/order/"+order, nil)
			return p.Status == want
		})
	}
	admin.Must(t, 202, nil, "POST", "/api/v1/payments", map[string]any{"orderId": order, "customerId": alice.ID, "amount": 500, "currency": "EUR"}, "Idempotency-Key", uuid.NewString())
	await("SUCCEEDED")
	if out, err := dlq("replay", id); err != nil {
		t.Fatal(out, err)
	}
	await("REFUNDED")
}
