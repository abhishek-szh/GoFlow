//go:build integration

package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/contracts/events"
	"goflow/pkg/cache"
	"goflow/pkg/messaging"
	"goflow/pkg/testkit"
	"goflow/services/inventory/internal/domain"
)

type fixture struct {
	*Store
	db *mongo.Database
}

func setup(t *testing.T, ttl time.Duration) fixture {
	t.Helper()
	t.Parallel()
	ctx, db := testkit.Context(t), testkit.Mongo(t)
	outbox, err := messaging.NewOutbox(ctx, db, nil, testkit.Log(), "inventory", "unused")
	if err != nil {
		t.Fatal(err)
	}
	redis := cache.NewClient("localhost:6379", testkit.Env(t, "REDIS_PASSWORD"))
	t.Cleanup(func() { _ = redis.Close() })
	s, err := New(ctx, db, outbox, redis, ttl, testkit.Log())
	if err != nil {
		t.Fatal(err)
	}
	return fixture{s, db}
}

func (f fixture) product(t *testing.T, sku string, quantity int64) string {
	t.Helper()
	p, err := f.CreateProduct(testkit.Context(t), domain.Product{Name: sku, SKU: sku, Price: 100, Currency: "EUR", Active: true}, quantity)
	if err != nil {
		t.Fatal(err)
	}
	return p.ID
}

// expect reads the database, not the cache.
func (f fixture) expect(t *testing.T, id string, available, reserved int64) {
	t.Helper()
	s, err := findOne[domain.Stock](testkit.Context(t), f.stock, bson.M{"_id": id})
	if err != nil || s.Available != available || s.Reserved != reserved {
		t.Errorf("stock %d available, %d reserved (%v); want %d, %d", s.Available, s.Reserved, err, available, reserved)
	}
}

func (f fixture) reserve(t *testing.T, order string, items ...domain.Item) domain.Reservation {
	t.Helper()
	r, err := f.Reserve(testkit.Context(t), order, items)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestConcurrentOrdersCannotOversell(t *testing.T) {
	f := setup(t, time.Hour)
	ctx := testkit.Context(t)
	const stock, orders = 10, 100
	id := f.product(t, "hot", stock)
	var won, lost atomic.Int64
	testkit.Together(orders, func(i int) {
		r, err := f.Reserve(ctx, fmt.Sprint("order-", i), []domain.Item{{ProductID: id, Quantity: int64(1 + i%3)}})
		switch {
		case err != nil:
			t.Errorf("order %d: %v", i, err)
		case r.Status == domain.Reserved:
			won.Add(int64(1 + i%3))
		case r.Status == domain.Rejected:
			lost.Add(1)
		}
	})
	if won.Load() > stock || lost.Load() == 0 {
		t.Errorf("%d units reserved of %d, %d orders rejected", won.Load(), stock, lost.Load())
	}
	f.expect(t, id, stock-won.Load(), won.Load())
	t.Logf("%d units reserved of %d", won.Load(), stock)
}

func TestConcurrentMultiProductOrdersInOppositeOrder(t *testing.T) {
	f := setup(t, time.Hour)
	ctx := testkit.Context(t)
	a, b := f.product(t, "a", 20), f.product(t, "b", 5)
	var won atomic.Int64
	testkit.Together(40, func(i int) {
		items := []domain.Item{{ProductID: a, Quantity: 1}, {ProductID: b, Quantity: 1}}
		if i%2 == 0 {
			slices.Reverse(items)
		}
		r, err := f.Reserve(ctx, fmt.Sprint("order-", i), items)
		if err != nil {
			t.Error(err)
		} else if r.Status == domain.Reserved {
			won.Add(1)
		}
	})
	if won.Load() != 5 {
		t.Errorf("%d orders won, want 5", won.Load())
	}
	f.expect(t, a, 15, 5) // nothing held for the orders that failed on b
	f.expect(t, b, 0, 5)
}

func TestReservationIsAllOrNothing(t *testing.T) {
	f := setup(t, time.Hour)
	a, b := f.product(t, "a", 10), f.product(t, "b", 1)
	if r := f.reserve(t, "o", domain.Item{ProductID: a, Quantity: 5}, domain.Item{ProductID: b, Quantity: 2}); r.Status != domain.Rejected || r.Reason == "" {
		t.Errorf("got %+v", r)
	}
	f.expect(t, a, 10, 0)
	f.expect(t, b, 1, 0)
	// The decision stands, even if stock arrives later: the order was told no.
	if _, err := f.Adjust(testkit.Context(t), b, "k", 10); err != nil {
		t.Fatal(err)
	}
	if r := f.reserve(t, "o", domain.Item{ProductID: a, Quantity: 5}, domain.Item{ProductID: b, Quantity: 2}); r.Status != domain.Rejected {
		t.Errorf("a rejected order got stock: %+v", r)
	}
	if got := testkit.EventTypes(t, f.db); !slices.Equal(got, []string{events.InventoryReservationFailed, events.InventoryReservationFailed}) {
		t.Errorf("events %v", got)
	}
}

func TestConcurrentDuplicateReservation(t *testing.T) {
	f := setup(t, time.Hour)
	ctx, id := testkit.Context(t), f.product(t, "a", 10)
	testkit.Together(20, func(int) {
		for { // the API and the consumer retry a lost race the same way
			_, err := f.Reserve(ctx, "o", []domain.Item{{ProductID: id, Quantity: 3}})
			if mongo.IsDuplicateKeyError(err) {
				continue
			}
			if err != nil {
				t.Error(err)
			}
			return
		}
	})
	f.expect(t, id, 7, 3)
	if _, err := f.Reserve(ctx, "o", []domain.Item{{ProductID: id, Quantity: 4}}); !errors.Is(err, domain.ErrConflict) {
		t.Errorf("a different request for the same order: %v", err)
	}
}

func TestReleaseAndConfirmHappenOnce(t *testing.T) {
	f := setup(t, time.Hour)
	ctx, id := testkit.Context(t), f.product(t, "a", 10)
	f.reserve(t, "released", domain.Item{ProductID: id, Quantity: 3})
	f.reserve(t, "confirmed", domain.Item{ProductID: id, Quantity: 2})
	testkit.Together(10, func(int) {
		if _, err := f.Release(ctx, "released", ""); err != nil {
			t.Error(err)
		}
		if _, err := f.Confirm(ctx, "confirmed"); err != nil {
			t.Error(err)
		}
	})
	f.expect(t, id, 8, 0)
	if _, err := f.Release(ctx, "confirmed", ""); !errors.Is(err, domain.ErrConflict) {
		t.Errorf("released sold goods: %v", err)
	}
	if r, err := f.Confirm(ctx, "released"); err != nil || r.Status != domain.Released {
		t.Errorf("confirmed released goods: %+v, %v", r, err)
	}
	f.expect(t, id, 8, 0)
}

func TestConfirmRacingRelease(t *testing.T) {
	f := setup(t, time.Hour)
	ctx, id := testkit.Context(t), f.product(t, "a", 100)
	for i := range 20 {
		order := fmt.Sprint("o", i)
		f.reserve(t, order, domain.Item{ProductID: id, Quantity: 1})
		testkit.Together(2, func(k int) {
			if k == 0 {
				_, _ = f.Confirm(ctx, order)
			} else {
				_, _ = f.Release(ctx, order, "")
			}
		})
	}
	sold, err := f.reservations.CountDocuments(ctx, bson.M{"status": domain.Confirmed})
	if err != nil {
		t.Fatal(err)
	}
	f.expect(t, id, 100-sold, 0)
}

func TestReleaseBeforeReservationBlocksIt(t *testing.T) {
	f := setup(t, time.Hour)
	ctx, id := testkit.Context(t), f.product(t, "a", 10)
	if _, err := f.Release(ctx, "o", "cancelled"); err != nil {
		t.Fatal(err)
	}
	if r := f.reserve(t, "o", domain.Item{ProductID: id, Quantity: 1}); r.Status != domain.Released {
		t.Errorf("a late request got stock: %+v", r)
	}
	f.expect(t, id, 10, 0)
	if got := testkit.EventTypes(t, f.db); !slices.Equal(got, []string{events.InventoryReleased, events.InventoryReservationFailed}) {
		t.Errorf("events %v", got)
	}
}

func TestExpiry(t *testing.T) {
	f := setup(t, 50*time.Millisecond)
	ctx, id := testkit.Context(t), f.product(t, "a", 10)
	f.reserve(t, "abandoned", domain.Item{ProductID: id, Quantity: 4})
	f.reserve(t, "late", domain.Item{ProductID: id, Quantity: 1})
	time.Sleep(60 * time.Millisecond)

	// Policy: past its expiry but not yet released, a reservation still counts.
	if r, err := f.Confirm(ctx, "late"); err != nil || r.Status != domain.Confirmed {
		t.Errorf("got %+v, %v", r, err)
	}
	testkit.Together(5, func(int) { // several instances sweep at once
		if _, err := f.ExpireDue(ctx); err != nil {
			t.Error(err)
		}
	})
	f.expect(t, id, 9, 0)
	if r, err := f.Confirm(ctx, "abandoned"); err != nil || r.Status != domain.Expired {
		t.Errorf("confirmed an expired reservation: %+v, %v", r, err)
	}
	want := []string{events.InventoryReserved, events.InventoryReserved, events.InventoryConfirmed, events.InventoryReleased, events.InventoryConfirmationFailed}
	if got := testkit.EventTypes(t, f.db); !slices.Equal(got, want) {
		t.Errorf("events %v, want %v", got, want)
	}
}

func TestInactiveAndUnknownProducts(t *testing.T) {
	f := setup(t, time.Hour)
	ctx, id := testkit.Context(t), f.product(t, "a", 10)
	if _, err := f.UpdateProduct(ctx, domain.Product{ID: id, Name: "a", SKU: "a", Price: 1, Currency: "EUR"}); err != nil {
		t.Fatal(err)
	}
	for order, product := range map[string]string{"o1": id, "o2": "nope"} {
		if r := f.reserve(t, order, domain.Item{ProductID: product, Quantity: 1}); r.Status != domain.Rejected {
			t.Errorf("%s: %+v", product, r)
		}
	}
	if _, err := f.CreateProduct(ctx, domain.Product{Name: "b", SKU: "a", Price: 1, Currency: "EUR"}, 0); !errors.Is(err, domain.ErrConflict) {
		t.Errorf("duplicate sku: %v", err)
	}
}

func TestAdjust(t *testing.T) {
	f := setup(t, time.Hour)
	ctx, id := testkit.Context(t), f.product(t, "a", 10)
	for range 2 {
		if s, err := f.Adjust(ctx, id, "restock", 5); err != nil || s.Available != 15 {
			t.Errorf("got %+v, %v", s, err)
		}
	}
	if _, err := f.Adjust(ctx, id, "restock", 6); !errors.Is(err, domain.ErrConflict) {
		t.Errorf("reused key: %v", err)
	}
	if _, err := f.Adjust(ctx, id, "shrink", -16); !errors.Is(err, domain.ErrConflict) {
		t.Errorf("below zero: %v", err)
	}
	f.expect(t, id, 15, 0)
}

func TestCachedReadsFollowWrites(t *testing.T) {
	f := setup(t, time.Hour)
	ctx, id := testkit.Context(t), f.product(t, "a", 10)
	check := func(price, available int64) {
		t.Helper()
		for range 2 {
			p, err1 := f.Product(ctx, id)
			s, err2 := f.Stock(ctx, id)
			if err := errors.Join(err1, err2); err != nil || p.Price != price || s.Available != available {
				t.Errorf("price %d, available %d (%v); want %d, %d", p.Price, s.Available, err, price, available)
			}
		}
	}
	check(100, 10)
	f.reserve(t, "o", domain.Item{ProductID: id, Quantity: 4})
	check(100, 6)
	if _, err := f.UpdateProduct(ctx, domain.Product{ID: id, Name: "a", SKU: "a", Price: 200, Currency: "EUR", Active: true}); err != nil {
		t.Fatal(err)
	}
	check(200, 6)
}

func TestInterruptedReservationLeavesNothing(t *testing.T) {
	f := setup(t, time.Hour)
	id := f.product(t, "a", 10)
	err := f.outbox.InTx(testkit.Context(t), func(ctx context.Context) error {
		if _, err := f.Reserve(ctx, "o", []domain.Item{{ProductID: id, Quantity: 5}}); err != nil {
			return err
		}
		return errors.New("the database went away before the commit")
	})
	if err == nil {
		t.Fatal("expected the error")
	}
	f.expect(t, id, 10, 0)
	if got := testkit.EventTypes(t, f.db); len(got) != 0 {
		t.Errorf("events %v", got)
	}
}

func BenchmarkProductRead(b *testing.B) {
	ctx, db := context.Background(), testkit.Mongo(b)
	outbox, err := messaging.NewOutbox(ctx, db, nil, testkit.Log(), "inventory", "unused")
	if err != nil {
		b.Fatal(err)
	}
	redis := cache.NewClient("localhost:6379", testkit.Env(b, "REDIS_PASSWORD"))
	defer func() { _ = redis.Close() }()
	s, err := New(ctx, db, outbox, redis, time.Hour, testkit.Log())
	if err != nil {
		b.Fatal(err)
	}
	p, err := s.CreateProduct(ctx, domain.Product{Name: "a", SKU: "a", Price: 1, Currency: "EUR", Active: true}, 1)
	if err != nil {
		b.Fatal(err)
	}
	for name, read := range map[string]func() error{
		"cache":    func() error { _, err := s.Product(ctx, p.ID); return err },
		"database": func() error { _, err := findOne[domain.Product](ctx, s.products, bson.M{"_id": p.ID}); return err },
	} {
		b.Run(name, func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := read(); err != nil {
						b.Error(err)
					}
				}
			})
		})
	}
}
