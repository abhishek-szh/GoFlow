package testkit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/pkg/mongodb"
)

// Gateway is the platform's address for programs on the host.
const Gateway = "http://localhost:8080"

// Response is an answer of the gateway.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// Client calls the gateway as one user, or anonymously with an empty Token.
type Client struct {
	Token string
	ID    string
}

var httpClient = &http.Client{Timeout: 20 * time.Second}

// Observe is called with every request and answer of Client, when set.
var Observe func(*http.Request, Response)

// Do sends body as JSON. header holds alternating names and values.
func (c Client) Do(method, path string, body any, header ...string) (Response, error) {
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return Response{}, err
		}
		payload = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, Gateway+path, payload)
	if err != nil {
		return Response{}, err
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return Response{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	r := Response{resp.StatusCode, resp.Header, b}
	if err == nil && Observe != nil {
		Observe(req, r)
	}
	return r, err
}

// Must sends a request, checks the status and decodes the answer into out.
func (c Client) Must(t testing.TB, status int, out any, method, path string, body any, header ...string) Response {
	t.Helper()
	r, err := c.Do(method, path, body, header...)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != status {
		t.Fatalf("%s %s: status %d, want %d: %s", method, path, r.Status, status, r.Body)
	}
	if out != nil {
		if err := json.Unmarshal(r.Body, out); err != nil {
			t.Fatalf("%s %s: %v in %s", method, path, err, r.Body)
		}
	}
	return r
}

// Login signs in. Sign-ins are rate limited, so tests share clients.
func Login(t testing.TB, email, password string) Client {
	t.Helper()
	var tokens struct{ AccessToken string }
	Client{}.Must(t, 200, &tokens, "POST", "/api/v1/auth/login", map[string]string{"email": email, "password": password})
	return Client{Token: tokens.AccessToken}
}

// NewCustomer registers and signs in a new customer.
func NewCustomer(t testing.TB) Client {
	t.Helper()
	email, password := uuid.NewString()+"@example.com", uuid.NewString()
	var user struct{ ID string }
	Client{}.Must(t, 201, &user, "POST", "/api/v1/auth/register", map[string]string{"email": email, "name": "Test", "password": password})
	c := Login(t, email, password)
	c.ID = user.ID
	return c
}

// Order is the part of an order that tests look at.
type Order struct {
	ID, Status  string
	TotalAmount int64
	History     []struct{ Status, Reason string }
}

// Stock is the stock of a product.
type Stock struct{ AvailableQuantity, ReservedQuantity int64 }

// NewProduct creates a product as admin and returns its ID.
func NewProduct(t testing.TB, admin Client, price, quantity int64) string {
	t.Helper()
	var p struct{ ProductID string }
	admin.Must(t, 201, &p, "POST", "/api/v1/inventory/products", map[string]any{"name": "Test", "sku": uuid.NewString(), "price": price, "currency": "EUR", "initialQuantity": quantity})
	return p.ProductID
}

// Place orders quantity units of a product.
func (c Client) Place(t testing.TB, product string, quantity int64) Order {
	t.Helper()
	var o Order
	c.Must(t, 201, &o, "POST", "/api/v1/orders", OrderBody(product, quantity), "Idempotency-Key", uuid.NewString())
	return o
}

// OrderBody is the request for one product.
func OrderBody(product string, quantity int64) any {
	return map[string]any{"items": []any{map[string]any{"productId": product, "quantity": quantity}}}
}

// AwaitOrder waits for a status and tolerates outages while waiting.
func (c Client) AwaitOrder(t testing.TB, id, status string, timeout time.Duration) Order {
	t.Helper()
	var o Order
	deadline := time.Now().Add(timeout)
	for {
		r, err := c.Do("GET", "/api/v1/orders/"+id, nil)
		if err == nil && r.Status == 200 && json.Unmarshal(r.Body, &o) == nil && o.Status == status {
			return o
		}
		if time.Now().After(deadline) {
			t.Fatalf("order %s is %s after %v, want %s (last answer %d, %v)", id, o.Status, timeout, status, r.Status, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// AwaitStock waits for a level; reads are cached for a moment.
func AwaitStock(t testing.TB, product string, want Stock, timeout time.Duration) {
	t.Helper()
	var s Stock
	deadline := time.Now().Add(timeout)
	for {
		r, err := Client{}.Do("GET", "/api/v1/inventory/"+product, nil)
		if err == nil && r.Status == 200 && json.Unmarshal(r.Body, &s) == nil && s == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("stock is %+v after %v, want %+v", s, timeout, want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

var databases struct {
	sync.Once
	client *mongo.Client
	err    error
}

// Databases gives access to the real service databases, for consistency checks
// only. The connection is shared and lives as long as the test process.
func Databases(t testing.TB) func(service string) *mongo.Database {
	t.Helper()
	databases.Do(func() {
		var db *mongo.Database
		uri := fmt.Sprintf("mongodb://root:%s@localhost:27017/admin?directConnection=true", Env(t, "MONGO_ROOT_PASSWORD"))
		if db, databases.err = mongodb.Connect(Context(t), Log(), uri); databases.err == nil {
			databases.client = db.Client()
		}
	})
	if databases.err != nil {
		t.Fatal(databases.err)
	}
	return func(service string) *mongo.Database { return databases.client.Database("goflow_" + service) }
}

// CheckConsistency compares what the services say about the same orders. Every
// order must be settled.
func CheckConsistency(t testing.TB, orderIDs []string) {
	t.Helper()
	ctx, database := Context(t), Databases(t)
	load := func(service, collection, key string) map[string]bson.M {
		cursor, err := database(service).Collection(collection).Find(ctx, bson.M{key: bson.M{"$in": orderIDs}})
		if err != nil {
			t.Fatal(err)
		}
		var docs []bson.M
		if err := cursor.All(ctx, &docs); err != nil {
			t.Fatal(err)
		}
		m := map[string]bson.M{}
		for _, d := range docs {
			id := d[key].(string)
			if m[id] != nil {
				t.Errorf("order %s has two entries in %s", id, collection)
			}
			m[id] = d
		}
		return m
	}
	orders, sagas := load("order", "orders", "_id"), load("order", "sagas", "orderId")
	reservations, payments := load("inventory", "reservations", "orderId"), load("payment", "payments", "orderId")
	status := func(m map[string]bson.M, id string) string {
		s, _ := m[id]["status"].(string)
		return s
	}
	counts := map[string]int{}
	for _, id := range orderIDs {
		got := status(orders, id)
		counts[got]++
		r, p, step := status(reservations, id), status(payments, id), sagas[id]["step"]
		ok := step == "DONE"
		switch got {
		case "CONFIRMED":
			ok = ok && r == "CONFIRMED" && p == "SUCCEEDED"
		case "REJECTED":
			ok = ok && r == "REJECTED" && p == ""
		case "FAILED":
			ok = ok && (r == "RELEASED" || r == "EXPIRED") && (p == "FAILED" || p == "REFUNDED" || p == "")
		case "CANCELLED":
			ok = ok && r == "RELEASED" && p == ""
		default:
			ok = false
		}
		if !ok {
			t.Errorf("order %s: %s, saga %v, reservation %q, payment %q", id, got, step, r, p)
		}
	}
	t.Logf("%d orders are consistent across services: %v", len(orderIDs), counts)
}
