//go:build fault

// Package fault breaks parts of the running platform while customers are
// ordering, and checks that every accepted order still ends in a consistent
// state. The tests stop and kill containers, so they run one after another.
package fault

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/pkg/testkit"
)

const recovery = 90 * time.Second

func compose(t *testing.T, args ...string) {
	t.Helper()
	cmd := exec.Command("docker", append([]string{"compose"}, args...)...)
	cmd.Dir = "../.."
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("docker compose %v: %v\n%s", args, err, out)
	}
}

// restore brings everything back, also after a failed test.
func restore(t *testing.T) {
	t.Helper()
	_ = exec.Command("sh", "-c", "cd ../.. && docker compose unpause").Run()
	compose(t, "up", "-d", "--no-build", "--wait", "gateway", "order", "inventory", "payment", "notification")
}

var signIn struct {
	sync.Once
	admin     testkit.Client
	customers [4]testkit.Client // one alone would run into the rate limit while retrying
}

func clients(t *testing.T) (admin, customer testkit.Client) {
	signIn.Do(func() {
		restore(t)
		signIn.admin = testkit.Login(t, testkit.Env(t, "ADMIN_EMAIL"), testkit.Env(t, "ADMIN_PASSWORD"))
		for i := range signIn.customers {
			signIn.customers[i] = testkit.NewCustomer(t)
		}
	})
	t.Cleanup(func() { restore(t) })
	return signIn.admin, signIn.customers[0]
}

// submit behaves like a careful client: it repeats a request with the same
// idempotency key until it gets an answer.
func submit(t *testing.T, c testkit.Client, product string) (id string) {
	key := uuid.NewString()
	for deadline := time.Now().Add(recovery); time.Now().Before(deadline); time.Sleep(300 * time.Millisecond) {
		r, err := c.Do("POST", "/api/v1/orders", testkit.OrderBody(product, 1), "Idempotency-Key", key)
		if err != nil || r.Status == 429 || r.Status >= 500 {
			continue
		}
		var o testkit.Order
		if (r.Status != 200 && r.Status != 201) || json.Unmarshal(r.Body, &o) != nil {
			t.Errorf("status %d: %s", r.Status, r.Body)
			return ""
		}
		return o.ID
	}
	t.Error("an order was never accepted")
	return ""
}

func countOrders(t *testing.T, filter bson.M) int64 {
	n, err := testkit.Databases(t)("order").Collection("orders").CountDocuments(testkit.Context(t), filter)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// duringOrders submits orders before, during and after disrupt and verifies
// the outcome of every single one.
func duringOrders(t *testing.T, disrupt func()) {
	t.Helper()
	admin, _ := clients(t)
	const orders, stock = 40, 30
	product := testkit.NewProduct(t, admin, 1000, stock)
	ids := make([]string, orders)
	var wg sync.WaitGroup
	for i := range orders {
		wg.Go(func() {
			time.Sleep(time.Duration(i) * 100 * time.Millisecond)
			ids[i] = submit(t, signIn.customers[i%len(signIn.customers)], product)
		})
	}
	time.Sleep(time.Second)
	start := time.Now()
	disrupt()
	wg.Wait()
	if t.Failed() {
		return
	}
	settled := bson.M{"_id": bson.M{"$in": ids}, "status": bson.M{"$in": bson.A{"CONFIRMED", "REJECTED"}}}
	testkit.Eventually(t, "every order is settled", recovery, func() bool { return countOrders(t, settled) == orders })
	t.Logf("all %d orders settled %v after the fault began", orders, time.Since(start).Round(100*time.Millisecond))
	if n := countOrders(t, bson.M{"items.productId": product}); n != orders {
		t.Errorf("%d orders exist, %d were submitted", n, orders)
	}
	if n := countOrders(t, bson.M{"items.productId": product, "status": "CONFIRMED"}); n != stock {
		t.Errorf("%d orders confirmed for %d units", n, stock)
	}
	testkit.CheckConsistency(t, ids)
	testkit.AwaitStock(t, product, testkit.Stock{}, 15*time.Second)
	awaitOutboxes(t)
}

func awaitOutboxes(t *testing.T) {
	t.Helper()
	database := testkit.Databases(t)
	for _, service := range []string{"order", "inventory", "payment", "notification"} {
		testkit.Eventually(t, "the outbox of "+service+" is empty", 30*time.Second, func() bool {
			n, err := database(service).Collection("outbox").CountDocuments(testkit.Context(t), bson.M{"publishedAt": bson.M{"$exists": false}})
			return err == nil && n == 0
		})
	}
}

func TestServicesAreKilled(t *testing.T) {
	for _, service := range []string{"order", "inventory", "payment", "gateway"} {
		t.Run(service, func(t *testing.T) {
			duringOrders(t, func() {
				compose(t, "kill", "-s", "SIGKILL", service)
				time.Sleep(time.Second)
				compose(t, "start", service)
			})
		})
	}
}

func TestAllServicesRestartGracefully(t *testing.T) {
	duringOrders(t, func() { compose(t, "restart", "order", "inventory", "payment", "notification") })
}

func TestMongoDBOutage(t *testing.T) {
	duringOrders(t, func() {
		compose(t, "stop", "mongodb")
		time.Sleep(3 * time.Second)
		compose(t, "start", "mongodb")
	})
}

func TestKafkaOutage(t *testing.T) {
	admin, customer := clients(t)
	product := testkit.NewProduct(t, admin, 1000, 5)
	compose(t, "stop", "kafka")
	// Orders are still accepted; they wait in the outbox.
	o := customer.Place(t, product, 1)
	time.Sleep(3 * time.Second)
	customer.AwaitOrder(t, o.ID, "PENDING", time.Second)
	compose(t, "start", "kafka")
	customer.AwaitOrder(t, o.ID, "CONFIRMED", recovery)
	testkit.CheckConsistency(t, []string{o.ID})

	duringOrders(t, func() {
		compose(t, "restart", "kafka")
	})
}

func TestRedisOutage(t *testing.T) {
	admin, customer := clients(t)
	product := testkit.NewProduct(t, admin, 1000, 5)
	compose(t, "stop", "redis")
	o := customer.Place(t, product, 1) // fail open
	customer.AwaitOrder(t, o.ID, "CONFIRMED", recovery)
	testkit.AwaitStock(t, product, testkit.Stock{AvailableQuantity: 4}, 10*time.Second)
	testkit.Client{}.Must(t, 503, nil, "POST", "/api/v1/auth/login", map[string]string{"email": "a@b.co", "password": "x"}) // fail closed
	compose(t, "start", "redis")
	testkit.Eventually(t, "sign-in works again", recovery, func() bool {
		r, err := testkit.Client{}.Do("POST", "/api/v1/auth/login", map[string]string{"email": "a@b.co", "password": "x"})
		return err == nil && r.Status == 401
	})
	testkit.CheckConsistency(t, []string{o.ID})
}

// A frozen process holds its connections open without answering, as a very slow
// network would.
func TestInventoryFreezes(t *testing.T) {
	duringOrders(t, func() {
		compose(t, "pause", "inventory")
		time.Sleep(8 * time.Second)
		compose(t, "unpause", "inventory")
	})
}

// Payment is down until the reservation has expired. The late payment succeeds,
// the stock is gone, and the money has to go back.
func TestReservationExpiresBeforePayment(t *testing.T) {
	admin, customer := clients(t)
	database := testkit.Databases(t)
	product := testkit.NewProduct(t, admin, 1000, 5)
	compose(t, "stop", "payment")
	o := customer.Place(t, product, 2)
	customer.AwaitOrder(t, o.ID, "PAYMENT_PENDING", recovery)
	update(t, database("inventory").Collection("reservations"), bson.M{"orderId": o.ID}, bson.M{"expiresAt": time.Now()})
	testkit.AwaitStock(t, product, testkit.Stock{AvailableQuantity: 5}, 20*time.Second)
	compose(t, "start", "payment")
	customer.AwaitOrder(t, o.ID, "FAILED", recovery)
	var p struct{ Status string }
	if customer.Must(t, 200, &p, "GET", "/api/v1/payments/order/"+o.ID, nil); p.Status != "REFUNDED" {
		t.Errorf("payment is %s", p.Status)
	}
	testkit.AwaitStock(t, product, testkit.Stock{AvailableQuantity: 5}, 10*time.Second)
	testkit.CheckConsistency(t, []string{o.ID})
}

func update(t *testing.T, c *mongo.Collection, filter, set bson.M) {
	t.Helper()
	r, err := c.UpdateOne(testkit.Context(t), filter, bson.M{"$set": set})
	if err != nil || r.MatchedCount != 1 {
		t.Fatal(fmt.Errorf("%d documents matched: %w", r.MatchedCount, err))
	}
}

// Every message of the payment service about an order is lost for good, which
// Kafka should not allow. The saga notices the silence and asks again.
func TestSagaRecoversFromALostAnswer(t *testing.T) {
	admin, customer := clients(t)
	database, ctx := testkit.Databases(t), testkit.Context(t)
	product := testkit.NewProduct(t, admin, 1000, 5)
	compose(t, "stop", "payment")
	o := customer.Place(t, product, 1)
	customer.AwaitOrder(t, o.ID, "PAYMENT_PENDING", recovery)
	// Mark the request as processed, so the payment service will skip it.
	var request struct {
		ID string `bson:"_id"`
	}
	if err := database("order").Collection("outbox").FindOne(ctx, bson.M{"key": o.ID, "type": "PaymentRequested"}).Decode(&request); err != nil {
		t.Fatal(err)
	}
	if _, err := database("payment").Collection("inbox").InsertOne(ctx, bson.M{"_id": request.ID, "processedAt": time.Now()}); err != nil {
		t.Fatal(err)
	}
	compose(t, "start", "payment")
	update(t, database("order").Collection("sagas"), bson.M{"orderId": o.ID}, bson.M{"nextCheckAt": time.Now()}) // instead of waiting five minutes
	customer.AwaitOrder(t, o.ID, "CONFIRMED", recovery)
	n, err := database("order").Collection("outbox").CountDocuments(ctx, bson.M{"key": o.ID, "type": "PaymentRequested"})
	if err != nil || n < 2 {
		t.Errorf("payment was requested %d times (%v)", n, err)
	}
	testkit.CheckConsistency(t, []string{o.ID})
}
