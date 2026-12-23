// Package store keeps products, stock and reservations in MongoDB.
//
// Every stock change is a conditional $inc inside a transaction that also moves
// the reservation to its next state and adds the event. Two transactions that
// touch the same product or reservation conflict, and MongoDB makes one of them
// start over, so neither overselling nor a double release can be committed.
package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"goflow/contracts/events"
	"goflow/pkg/cache"
	"goflow/pkg/messaging"
	"goflow/services/inventory/internal/domain"
)

var reservations = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_reservations_total", Help: "Reservations that reached a status."}, []string{"status"})

const (
	productTTL = 5 * time.Minute
	stockTTL   = 10 * time.Second
)

// Store is the inventory database.
type Store struct {
	products, stock, reservations, adjustments *mongo.Collection

	outbox         *messaging.Outbox
	productCache   *cache.Cache[domain.Product]
	stockCache     *cache.Cache[domain.Stock]
	reservationTTL time.Duration
}

// New creates the indexes the queries rely on.
func New(ctx context.Context, db *mongo.Database, outbox *messaging.Outbox, redis *redis.Client, reservationTTL time.Duration, log *slog.Logger) (*Store, error) {
	s := &Store{products: db.Collection("products"), stock: db.Collection("stock"), reservations: db.Collection("reservations"), adjustments: db.Collection("adjustments"),
		outbox: outbox, productCache: cache.New[domain.Product](redis, log, "product", productTTL), stockCache: cache.New[domain.Stock](redis, log, "stock", stockTTL),
		reservationTTL: reservationTTL}
	_, err := s.products.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "sku", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "active", Value: 1}, {Key: "_id", Value: -1}}},
	})
	if err == nil {
		_, err = s.reservations.Indexes().CreateMany(ctx, []mongo.IndexModel{
			{Keys: bson.D{{Key: "orderId", Value: 1}}, Options: options.Index().SetUnique(true)},
			{Keys: bson.D{{Key: "expiresAt", Value: 1}}, Options: options.Index().SetPartialFilterExpression(bson.M{"status": domain.Reserved})},
		})
	}
	if err == nil {
		_, err = s.adjustments.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "at", Value: 1}}, Options: options.Index().SetExpireAfterSeconds(7 * 24 * 3600)})
	}
	if err != nil {
		return nil, fmt.Errorf("inventory indexes: %w", err)
	}
	return s, nil
}

// record is a reservation plus the origin its later events continue from.
type record struct {
	domain.Reservation `bson:",inline"`
	Origin             messaging.Origin `bson:"origin"`
}

// move changes the stock of a product. The filter makes negative stock
// impossible even if a caller's checks were wrong.
func (s *Store) move(ctx context.Context, productID string, available, reserved int64) error {
	res, err := s.stock.UpdateOne(ctx,
		bson.M{"_id": productID, "available": bson.M{"$gte": -available}, "reserved": bson.M{"$gte": -reserved}},
		bson.M{"$inc": bson.M{"available": available, "reserved": reserved, "version": 1}, "$set": bson.M{"updatedAt": time.Now()}})
	if err == nil && res.MatchedCount != 1 {
		err = fmt.Errorf("stock of %s cannot change by %d available, %d reserved", productID, available, reserved)
	}
	return err
}

func (s *Store) emit(ctx context.Context, eventType string, r domain.Reservation) error {
	return s.outbox.Add(ctx, events.ForOrder(eventType, r.OrderID, events.InventoryPayload{OrderID: r.OrderID, ReservationID: r.ID, Reason: r.Reason}))
}

func (s *Store) insert(ctx context.Context, r domain.Reservation) error {
	_, err := s.reservations.InsertOne(ctx, record{r, messaging.OriginOf(ctx)})
	if err == nil {
		s.settled(ctx, r)
	}
	return err
}

func (s *Store) settled(ctx context.Context, r domain.Reservation) {
	messaging.AfterCommit(ctx, func() {
		reservations.WithLabelValues(string(r.Status)).Inc()
		if len(r.Items) > 0 && r.Status != domain.Rejected {
			ids := make([]string, len(r.Items))
			for i, it := range r.Items {
				ids[i] = it.ProductID
			}
			s.stockCache.Invalidate(ctx, ids...)
		}
	})
}

// Reserve holds stock for all items or for none. The decision is stored, also
// when it is negative, and repeating the request returns and re-announces it.
func (s *Store) Reserve(ctx context.Context, orderID string, items []domain.Item) (r domain.Reservation, err error) {
	if err := domain.ValidateReservation(orderID, items); err != nil {
		return r, err
	}
	// Transactions that lock products in one order cannot block each other in a circle.
	items = slices.SortedFunc(slices.Values(items), func(a, b domain.Item) int { return strings.Compare(a.ProductID, b.ProductID) })
	err = s.outbox.InTx(ctx, func(ctx context.Context) error {
		r, err = findOne[domain.Reservation](ctx, s.reservations, bson.M{"orderId": orderID})
		if err == nil {
			return s.repeat(ctx, r, items)
		}
		if !errors.Is(err, domain.ErrNotFound) {
			return err
		}
		ids := make([]string, len(items))
		for i, it := range items {
			ids[i] = it.ProductID
		}
		products, err := s.ActiveProducts(ctx, ids)
		if err != nil {
			return err
		}
		levels, err := findAll[domain.Stock](ctx, s.stock, bson.M{"_id": bson.M{"$in": ids}})
		if err != nil {
			return err
		}
		active, stock := map[string]bool{}, map[string]domain.Stock{}
		for _, p := range products {
			active[p.ID] = true
		}
		for _, l := range levels {
			stock[l.ProductID] = l
		}

		now := time.Now().UTC().Truncate(time.Millisecond)
		r = domain.Reservation{ID: uuid.NewString(), OrderID: orderID, Items: items, Status: domain.Reserved,
			CreatedAt: now, UpdatedAt: now, ExpiresAt: now.Add(s.reservationTTL)}
		if r.Reason = domain.Shortage(items, active, stock); r.Reason != "" {
			r.Status = domain.Rejected
			return errors.Join(s.insert(ctx, r), s.emit(ctx, events.InventoryReservationFailed, r))
		}
		for _, it := range items {
			if err := s.move(ctx, it.ProductID, -it.Quantity, it.Quantity); err != nil {
				return err
			}
		}
		if err := s.insert(ctx, r); err != nil {
			return err
		}
		return s.emit(ctx, events.InventoryReserved, r)
	})
	return r, err
}

func (s *Store) repeat(ctx context.Context, r domain.Reservation, items []domain.Item) error {
	// A release that arrived first leaves a reservation without items.
	if len(r.Items) > 0 && !domain.SameItems(r.Items, items) {
		return fmt.Errorf("%w: order %s already has a reservation for other items", domain.ErrConflict, r.OrderID)
	}
	switch r.Status {
	case domain.Reserved:
		return s.emit(ctx, events.InventoryReserved, r)
	case domain.Confirmed:
		return s.emit(ctx, events.InventoryConfirmed, r)
	}
	if r.Reason == "" {
		r.Reason = "the reservation is " + strings.ToLower(string(r.Status))
	}
	return s.emit(ctx, events.InventoryReservationFailed, r)
}

// finish moves an open reservation to a final state and settles its stock.
func (s *Store) finish(ctx context.Context, r *domain.Reservation, to domain.Status, reason string) error {
	for _, it := range r.Items {
		back := it.Quantity
		if to == domain.Confirmed {
			back = 0
		}
		if err := s.move(ctx, it.ProductID, back, -it.Quantity); err != nil {
			return err
		}
	}
	r.Status, r.Reason, r.UpdatedAt = to, reason, time.Now().UTC().Truncate(time.Millisecond)
	res, err := s.reservations.UpdateOne(ctx, bson.M{"_id": r.ID, "status": domain.Reserved},
		bson.M{"$set": bson.M{"status": to, "reason": reason, "updatedAt": r.UpdatedAt}})
	if err == nil && res.MatchedCount != 1 {
		err = fmt.Errorf("reservation %s changed concurrently", r.ID)
	}
	if err == nil {
		s.settled(ctx, *r)
	}
	return err
}

// Confirm sells the reserved units. A reservation past its expiry is still
// honoured until the sweeper has actually released it; after that the answer is
// InventoryConfirmationFailed, never a silent new reservation.
func (s *Store) Confirm(ctx context.Context, orderID string) (r domain.Reservation, err error) {
	err = s.outbox.InTx(ctx, func(ctx context.Context) error {
		r, err = findOne[domain.Reservation](ctx, s.reservations, bson.M{"orderId": orderID})
		if errors.Is(err, domain.ErrNotFound) {
			return s.emit(ctx, events.InventoryConfirmationFailed, domain.Reservation{ID: "none", OrderID: orderID, Reason: "there is no reservation"})
		}
		if err != nil {
			return err
		}
		switch r.Status {
		case domain.Reserved:
			if err := s.finish(ctx, &r, domain.Confirmed, ""); err != nil {
				return err
			}
			return s.emit(ctx, events.InventoryConfirmed, r)
		case domain.Confirmed:
			return s.emit(ctx, events.InventoryConfirmed, r)
		}
		failed := r
		failed.Reason = "the reservation is " + strings.ToLower(string(r.Status))
		return s.emit(ctx, events.InventoryConfirmationFailed, failed)
	})
	return r, err
}

// Release returns reserved units to stock. Releasing an order that has no
// reservation leaves a marker, so a reservation request arriving later is refused.
func (s *Store) Release(ctx context.Context, orderID, reason string) (r domain.Reservation, err error) {
	err = s.outbox.InTx(ctx, func(ctx context.Context) error {
		r, err = findOne[domain.Reservation](ctx, s.reservations, bson.M{"orderId": orderID})
		switch {
		case errors.Is(err, domain.ErrNotFound):
			now := time.Now().UTC().Truncate(time.Millisecond)
			r = domain.Reservation{ID: uuid.NewString(), OrderID: orderID, Items: []domain.Item{}, Status: domain.Released, Reason: reason, CreatedAt: now, UpdatedAt: now, ExpiresAt: now}
			if err := s.insert(ctx, r); err != nil {
				return err
			}
		case err != nil:
			return err
		case r.Status == domain.Reserved:
			if err := s.finish(ctx, &r, domain.Released, reason); err != nil {
				return err
			}
		case r.Status == domain.Confirmed:
			return fmt.Errorf("%w: the reservation of order %s is already confirmed", domain.ErrConflict, orderID)
		}
		return s.emit(ctx, events.InventoryReleased, r)
	})
	return r, err
}

// Reservation finds one by its ID.
func (s *Store) Reservation(ctx context.Context, id string) (domain.Reservation, error) {
	return findOne[domain.Reservation](ctx, s.reservations, bson.M{"_id": id})
}

// ExpireDue releases reservations past their expiry. Everything it needs is in
// the database, so it picks up after a restart, and several instances may run it.
func (s *Store) ExpireDue(ctx context.Context) (more bool, err error) {
	const batch = 100
	due, err := findAll[record](ctx, s.reservations, bson.M{"status": domain.Reserved, "expiresAt": bson.M{"$lte": time.Now()}},
		options.Find().SetSort(bson.D{{Key: "expiresAt", Value: 1}}).SetLimit(batch))
	if err != nil {
		return false, err
	}
	var failed error
	for _, d := range due {
		err := s.outbox.InTx(d.Origin.Context(ctx), func(ctx context.Context) error {
			r, err := findOne[domain.Reservation](ctx, s.reservations, bson.M{"_id": d.ID})
			if err != nil || r.Status != domain.Reserved {
				return err // settled since the query
			}
			if err := s.finish(ctx, &r, domain.Expired, "the reservation expired"); err != nil {
				return err
			}
			return s.emit(ctx, events.InventoryReleased, r)
		})
		if err != nil {
			failed = errors.Join(failed, fmt.Errorf("expire reservation %s: %w", d.ID, err))
		}
	}
	return len(due) == batch, failed
}
