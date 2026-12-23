// Package app implements the use cases of the order service.
package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"goflow/contracts/events"
	"goflow/pkg/messaging"
	"goflow/services/order/internal/domain"
)

var (
	stuck  = promauto.NewGauge(prometheus.GaugeOpts{Name: "goflow_sagas_stuck", Help: "Unfinished sagas that were retried several times."})
	resent = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_saga_retries_total", Help: "Saga steps asked again."}, []string{"step"})
)

// Errors callers can act on.
var (
	ErrNotFound           = errors.New("order not found")
	ErrDuplicate          = errors.New("idempotency key already used")
	ErrKeyReused          = errors.New("idempotency key was used with a different request")
	ErrCatalogUnavailable = errors.New("the product catalogue is unavailable")
)

// IdempotencyRecord ties a customer's key to the order it created.
type IdempotencyRecord struct {
	ID          string    `bson:"_id"` // customer ID and key
	RequestHash string    `bson:"requestHash"`
	OrderID     string    `bson:"orderId"`
	CreatedAt   time.Time `bson:"createdAt"`
}

// ListFilter selects orders, newest first. An empty CustomerID means all.
type ListFilter struct {
	CustomerID string
	Before     string
	Limit      int
}

// Mutation changes an order and its saga and returns events to publish. ok is
// false when there is nothing to store.
type Mutation func(*domain.Order, *domain.Saga) (evs []events.Event, ok bool, err error)

// Repository stores orders. Create and Update are atomic, events included.
type Repository interface {
	FindIdempotency(ctx context.Context, id string) (*IdempotencyRecord, error)
	Create(ctx context.Context, o domain.Order, s domain.Saga, r IdempotencyRecord, evs []events.Event) error
	Get(ctx context.Context, id string) (domain.Order, error)
	List(ctx context.Context, f ListFilter) ([]domain.Order, error)
	Update(ctx context.Context, orderID string, fn Mutation) (domain.Order, error)
	DueSagas(ctx context.Context, now time.Time, limit int) ([]domain.Saga, error)
	CountStuck(ctx context.Context) (int64, error)
}

// Catalog returns current prices. Unknown and inactive products are left out.
type Catalog interface {
	Prices(ctx context.Context, productIDs []string) (map[string]domain.Price, error)
}

// Service is the order application.
type Service struct {
	repo        Repository
	catalog     Catalog
	stepTimeout time.Duration
	log         *slog.Logger
}

// New builds the service.
func New(repo Repository, catalog Catalog, stepTimeout time.Duration, log *slog.Logger) *Service {
	return &Service{repo: repo, catalog: catalog, stepTimeout: stepTimeout, log: log}
}

// CreateCommand is a customer's request for an order.
type CreateCommand struct {
	CustomerID     string
	CustomerEmail  string
	IdempotencyKey string
	CorrelationID  string
	Lines          []domain.Line
}

// Create places an order once per idempotency key. created is false when the
// key was seen before and the earlier order is returned.
func (s *Service) Create(ctx context.Context, cmd CreateCommand) (o domain.Order, created bool, err error) {
	if err := domain.ValidateLines(cmd.Lines); err != nil {
		return o, false, err
	}
	body, err := json.Marshal(cmd.Lines)
	if err != nil {
		return o, false, err
	}
	hash := sha256.Sum256(body)
	record := IdempotencyRecord{ID: cmd.CustomerID + ":" + cmd.IdempotencyKey, RequestHash: hex.EncodeToString(hash[:])}
	if o, found, err := s.replay(ctx, record); found || err != nil {
		return o, false, err
	}

	ids := make([]string, len(cmd.Lines))
	for i, l := range cmd.Lines {
		ids[i] = l.ProductID
	}
	prices, err := s.catalog.Prices(ctx, ids)
	if err != nil {
		return o, false, errors.Join(ErrCatalogUnavailable, err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	o, err = domain.NewOrder(cmd.CustomerID, cmd.CustomerEmail, cmd.Lines, prices, now)
	if err != nil {
		return o, false, err
	}
	w, evs := domain.Start(&o, cmd.CorrelationID, s.stepTimeout, now)
	record.OrderID, record.CreatedAt = o.ID, now
	err = s.repo.Create(messaging.WithCause(ctx, cmd.CorrelationID, ""), o, *w.Saga, record, evs)
	if errors.Is(err, ErrDuplicate) { // a concurrent request with the same key won
		o, found, err := s.replay(ctx, record)
		if err == nil && !found {
			err = ErrDuplicate
		}
		return o, false, err
	}
	if err != nil {
		return o, false, err
	}
	s.log.InfoContext(ctx, "order created", "order_id", o.ID, "correlation_id", cmd.CorrelationID)
	return o, true, nil
}

func (s *Service) replay(ctx context.Context, want IdempotencyRecord) (o domain.Order, found bool, err error) {
	got, err := s.repo.FindIdempotency(ctx, want.ID)
	if err != nil || got == nil {
		return o, false, err
	}
	if got.RequestHash != want.RequestHash {
		return o, false, ErrKeyReused
	}
	o, err = s.repo.Get(ctx, got.OrderID)
	return o, err == nil, err
}

// Get returns one order.
func (s *Service) Get(ctx context.Context, id string) (domain.Order, error) {
	return s.repo.Get(ctx, id)
}

// List returns up to f.Limit orders.
func (s *Service) List(ctx context.Context, f ListFilter) ([]domain.Order, error) {
	return s.repo.List(ctx, f)
}

func (s *Service) workflow(o *domain.Order, saga *domain.Saga) domain.Workflow {
	return domain.Workflow{Order: o, Saga: saga, StepTimeout: s.stepTimeout}
}

// Cancel stops an order that has not reached payment. Repeating it is harmless.
func (s *Service) Cancel(ctx context.Context, id, correlationID string) (domain.Order, error) {
	return s.repo.Update(messaging.WithCause(ctx, correlationID, ""), id, func(o *domain.Order, saga *domain.Saga) ([]events.Event, bool, error) {
		if o.Status == domain.Cancelled {
			return nil, false, nil
		}
		evs, err := s.workflow(o, saga).Cancel(time.Now().UTC())
		return evs, err == nil, err
	})
}

// HandleAnswer advances the saga. It runs in the consumer's transaction.
func (s *Service) HandleAnswer(ctx context.Context, e events.Envelope) error {
	var p events.OrderReferencePayload // the fields every answer has
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return messaging.Permanent(fmt.Errorf("decode %s payload: %w", e.EventType, err))
	}
	_, err := s.repo.Update(ctx, p.OrderID, func(o *domain.Order, saga *domain.Saga) ([]events.Event, bool, error) {
		evs, handled, err := s.workflow(o, saga).Handle(e.EventType, p.Reason, time.Now().UTC())
		if err == nil && !handled {
			s.log.InfoContext(ctx, "answer ignored: the saga is not waiting for it", "order_id", o.ID, "event_type", e.EventType, "step", saga.Step)
		}
		return evs, handled, err
	})
	if errors.Is(err, ErrNotFound) {
		// Reservations and payments can also be made directly through their APIs.
		s.log.WarnContext(ctx, "answer for an unknown order ignored", "order_id", p.OrderID, "event_type", e.EventType)
		return nil
	}
	return err
}

// Recover asks again for every step that has waited too long.
func (s *Service) Recover(ctx context.Context) (more bool, err error) {
	const batch = 100
	n, err := s.repo.CountStuck(ctx)
	if err != nil {
		return false, err
	}
	stuck.Set(float64(n))
	due, err := s.repo.DueSagas(ctx, time.Now().UTC(), batch)
	if err != nil {
		return false, err
	}
	var failed error
	for _, d := range due {
		_, err := s.repo.Update(messaging.WithCause(ctx, d.CorrelationID, ""), d.OrderID, func(o *domain.Order, saga *domain.Saga) ([]events.Event, bool, error) {
			evs := s.workflow(o, saga).Retry(time.Now().UTC())
			return evs, len(evs) > 0, nil
		})
		if err != nil {
			failed = errors.Join(failed, fmt.Errorf("recover order %s: %w", d.OrderID, err))
			continue // one bad saga must not hold up the others
		}
		resent.WithLabelValues(string(d.Step)).Inc()
		s.log.WarnContext(ctx, "saga step timed out; asked again", "order_id", d.OrderID, "step", d.Step, "retry", d.RetryCount+1, "correlation_id", d.CorrelationID)
	}
	return len(due) == batch, failed
}
