// Package store keeps orders in MongoDB.
package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"goflow/contracts/events"
	"goflow/pkg/cache"
	"goflow/pkg/messaging"
	"goflow/services/order/internal/app"
	"goflow/services/order/internal/domain"
)

var orders = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_orders_total", Help: "Orders that reached a status."}, []string{"status"})

const (
	idempotencyRetention = 24 * time.Hour
	cacheTTL             = 30 * time.Second
)

// Store implements app.Repository.
type Store struct {
	orders *mongo.Collection
	sagas  *mongo.Collection
	keys   *mongo.Collection
	outbox *messaging.Outbox
	cache  *cache.Cache[domain.Order]
}

var _ app.Repository = (*Store)(nil)

// New creates the indexes the queries rely on.
func New(ctx context.Context, db *mongo.Database, outbox *messaging.Outbox, redis *redis.Client, log *slog.Logger) (*Store, error) {
	s := &Store{orders: db.Collection("orders"), sagas: db.Collection("sagas"), keys: db.Collection("idempotency_keys"),
		outbox: outbox, cache: cache.New[domain.Order](redis, log, "order", cacheTTL)}
	_, err := s.orders.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "customerId", Value: 1}, {Key: "_id", Value: -1}}})
	if err == nil {
		_, err = s.sagas.Indexes().CreateMany(ctx, []mongo.IndexModel{
			{Keys: bson.D{{Key: "orderId", Value: 1}}, Options: options.Index().SetUnique(true)},
			{Keys: bson.D{{Key: "nextCheckAt", Value: 1}}, Options: options.Index().SetSparse(true)},
		})
	}
	if err == nil {
		_, err = s.keys.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "createdAt", Value: 1}},
			Options: options.Index().SetExpireAfterSeconds(int32(idempotencyRetention.Seconds()))})
	}
	if err != nil {
		return nil, fmt.Errorf("order indexes: %w", err)
	}
	return s, nil
}

// FindIdempotency returns nil when the key is unused.
func (s *Store) FindIdempotency(ctx context.Context, id string) (*app.IdempotencyRecord, error) {
	var r app.IdempotencyRecord
	err := s.keys.FindOne(ctx, bson.M{"_id": id}).Decode(&r)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	return &r, err
}

// Create stores everything about a new order, or nothing.
func (s *Store) Create(ctx context.Context, o domain.Order, saga domain.Saga, r app.IdempotencyRecord, evs []events.Event) error {
	err := s.outbox.InTx(ctx, func(ctx context.Context) error {
		if _, err := s.keys.InsertOne(ctx, r); err != nil {
			return err
		}
		if _, err := s.orders.InsertOne(ctx, o); err != nil {
			return err
		}
		if _, err := s.sagas.InsertOne(ctx, saga); err != nil {
			return err
		}
		messaging.AfterCommit(ctx, func() { orders.WithLabelValues(string(o.Status)).Inc() })
		return s.outbox.Add(ctx, evs...)
	})
	if mongo.IsDuplicateKeyError(err) {
		return app.ErrDuplicate
	}
	return err
}

// Get may return a cached copy, so it is for display, not for decisions.
func (s *Store) Get(ctx context.Context, id string) (domain.Order, error) {
	return s.cache.Get(ctx, id, func(ctx context.Context) (domain.Order, error) { return s.load(ctx, id) })
}

func (s *Store) load(ctx context.Context, id string) (o domain.Order, err error) {
	err = s.orders.FindOne(ctx, bson.M{"_id": id}).Decode(&o)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = app.ErrNotFound
	}
	return o, err
}

// List sorts by ID, which is time-ordered and unique, so pages are stable.
func (s *Store) List(ctx context.Context, f app.ListFilter) ([]domain.Order, error) {
	filter := bson.M{}
	if f.CustomerID != "" {
		filter["customerId"] = f.CustomerID
	}
	if f.Before != "" {
		filter["_id"] = bson.M{"$lt": f.Before}
	}
	cursor, err := s.orders.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: -1}}).SetLimit(int64(f.Limit)))
	if err != nil {
		return nil, err
	}
	var out []domain.Order
	return out, cursor.All(ctx, &out)
}

// Update applies fn in a transaction, joining the consumer's if there is one.
func (s *Store) Update(ctx context.Context, orderID string, fn app.Mutation) (o domain.Order, err error) {
	err = s.outbox.InTx(ctx, func(ctx context.Context) error {
		var saga domain.Saga
		if o, err = s.load(ctx, orderID); err != nil {
			return err
		}
		if err := s.sagas.FindOne(ctx, bson.M{"orderId": orderID}).Decode(&saga); err != nil {
			return fmt.Errorf("saga of order %s: %w", orderID, err)
		}
		before := o.Status
		evs, ok, err := fn(&o, &saga)
		if err != nil || !ok {
			return err
		}
		// Replaces need no version check: a concurrent writer of either document
		// causes a write conflict, and the transaction starts over.
		if _, err := s.sagas.ReplaceOne(ctx, bson.M{"_id": saga.ID}, saga); err != nil {
			return err
		}
		if o.Status != before {
			o.Version++
			if _, err := s.orders.ReplaceOne(ctx, bson.M{"_id": o.ID}, o); err != nil {
				return err
			}
			status := o.Status
			messaging.AfterCommit(ctx, func() {
				orders.WithLabelValues(string(status)).Inc()
				s.cache.Invalidate(ctx, orderID)
			})
		}
		return s.outbox.Add(ctx, evs...)
	})
	return o, err
}

// DueSagas lists sagas whose current step has waited too long.
func (s *Store) DueSagas(ctx context.Context, now time.Time, limit int) ([]domain.Saga, error) {
	cursor, err := s.sagas.Find(ctx, bson.M{"nextCheckAt": bson.M{"$lte": now}}, options.Find().SetSort(bson.D{{Key: "nextCheckAt", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	var out []domain.Saga
	return out, cursor.All(ctx, &out)
}

// CountStuck counts unfinished sagas that keep being retried.
func (s *Store) CountStuck(ctx context.Context) (int64, error) {
	return s.sagas.CountDocuments(ctx, bson.M{"nextCheckAt": bson.M{"$gt": time.Time{}}, "retryCount": bson.M{"$gte": domain.StuckAfter}})
}
