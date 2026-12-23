package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"goflow/pkg/messaging"
	"goflow/services/inventory/internal/domain"
)

// CreateProduct adds a product together with its initial stock.
func (s *Store) CreateProduct(ctx context.Context, p domain.Product, quantity int64) (domain.Product, error) {
	if err := errors.Join(p.Validate(), domain.ValidateQuantity(quantity)); err != nil {
		return p, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	p.ID, p.CreatedAt, p.UpdatedAt = uuid.Must(uuid.NewV7()).String(), now, now
	err := s.outbox.InTx(ctx, func(ctx context.Context) error {
		if _, err := s.products.InsertOne(ctx, p); err != nil {
			return err
		}
		_, err := s.stock.InsertOne(ctx, domain.Stock{ProductID: p.ID, Available: quantity, Version: 1, UpdatedAt: now})
		return err
	})
	if mongo.IsDuplicateKeyError(err) {
		err = fmt.Errorf("%w: sku %s already exists", domain.ErrConflict, p.SKU)
	}
	return p, err
}

// UpdateProduct replaces the editable fields of a product.
func (s *Store) UpdateProduct(ctx context.Context, p domain.Product) (out domain.Product, err error) {
	if err := p.Validate(); err != nil {
		return p, err
	}
	err = s.products.FindOneAndUpdate(ctx, bson.M{"_id": p.ID}, bson.M{"$set": bson.M{
		"name": p.Name, "description": p.Description, "sku": p.SKU, "price": p.Price, "currency": p.Currency, "active": p.Active,
		"updatedAt": time.Now()}}, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&out)
	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
		return out, domain.ErrNotFound
	case mongo.IsDuplicateKeyError(err):
		return out, fmt.Errorf("%w: sku %s already exists", domain.ErrConflict, p.SKU)
	case err == nil:
		s.productCache.Invalidate(ctx, p.ID)
	}
	return out, err
}

func findOne[T any](ctx context.Context, c *mongo.Collection, filter bson.M) (v T, err error) {
	err = c.FindOne(ctx, filter).Decode(&v)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = domain.ErrNotFound
	}
	return v, err
}

func findAll[T any](ctx context.Context, c *mongo.Collection, filter bson.M, opts ...options.Lister[options.FindOptions]) ([]T, error) {
	cursor, err := c.Find(ctx, filter, opts...)
	if err != nil {
		return nil, err
	}
	var out []T
	return out, cursor.All(ctx, &out)
}

// Product may return a cached copy.
func (s *Store) Product(ctx context.Context, id string) (domain.Product, error) {
	return s.productCache.Get(ctx, id, func(ctx context.Context) (domain.Product, error) {
		return findOne[domain.Product](ctx, s.products, bson.M{"_id": id})
	})
}

// Stock may return a cached copy. It is for display: reservations never use it.
func (s *Store) Stock(ctx context.Context, productID string) (domain.Stock, error) {
	return s.stockCache.Get(ctx, productID, func(ctx context.Context) (domain.Stock, error) {
		return findOne[domain.Stock](ctx, s.stock, bson.M{"_id": productID})
	})
}

// Products lists active products, newest first.
func (s *Store) Products(ctx context.Context, before string, limit int) ([]domain.Product, error) {
	filter := bson.M{"active": true}
	if before != "" {
		filter["_id"] = bson.M{"$lt": before}
	}
	return findAll[domain.Product](ctx, s.products, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: -1}}).SetLimit(int64(limit)))
}

// ActiveProducts reads current prices from the database, never from the cache.
func (s *Store) ActiveProducts(ctx context.Context, ids []string) ([]domain.Product, error) {
	return findAll[domain.Product](ctx, s.products, bson.M{"_id": bson.M{"$in": ids}, "active": true})
}

// Adjust adds delta to the available stock, once per key.
func (s *Store) Adjust(ctx context.Context, productID, key string, delta int64) (out domain.Stock, err error) {
	if err := domain.ValidateDelta(delta); err != nil {
		return out, err
	}
	type adjustment struct {
		ID    string    `bson:"_id"`
		Delta int64     `bson:"delta"`
		At    time.Time `bson:"at"`
	}
	id := productID + ":" + key
	err = s.outbox.InTx(ctx, func(ctx context.Context) error {
		done, err := findOne[adjustment](ctx, s.adjustments, bson.M{"_id": id})
		if err == nil {
			if done.Delta != delta {
				return fmt.Errorf("%w: the idempotency key was used with a different delta", domain.ErrConflict)
			}
			out, err = findOne[domain.Stock](ctx, s.stock, bson.M{"_id": productID})
			return err
		}
		if !errors.Is(err, domain.ErrNotFound) {
			return err
		}
		if out, err = findOne[domain.Stock](ctx, s.stock, bson.M{"_id": productID}); err != nil {
			return err
		}
		if out.Available+delta < 0 {
			return fmt.Errorf("%w: only %d units are available", domain.ErrConflict, out.Available)
		}
		if err := domain.ValidateQuantity(out.Available + delta); err != nil {
			return err
		}
		if err := s.move(ctx, productID, delta, 0); err != nil {
			return err
		}
		out.Available, out.Version = out.Available+delta, out.Version+1
		_, err = s.adjustments.InsertOne(ctx, adjustment{ID: id, Delta: delta, At: time.Now()})
		messaging.AfterCommit(ctx, func() { s.stockCache.Invalidate(ctx, productID) })
		return err
	})
	return out, err
}
