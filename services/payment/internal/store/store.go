// Package store keeps payments in MongoDB and settles them with the provider.
//
// Accepting a payment and talking to the provider are separate. The request is
// first committed as PENDING; workers then claim open payments and settle them.
// The same loop therefore serves new payments, retries, restarts and
// reconciliation, and a payment is never charged on a guess: from the second
// attempt on, the provider is first asked what it already did.
package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.opentelemetry.io/otel/trace"

	"goflow/contracts/events"
	"goflow/pkg/messaging"
	"goflow/pkg/observability"
	"goflow/pkg/worker"
	"goflow/services/payment/internal/domain"
	"goflow/services/payment/internal/provider"
)

var (
	payments  = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_payments_total", Help: "Payments that reached a status."}, []string{"status"})
	unclear   = promauto.NewCounter(prometheus.CounterOpts{Name: "goflow_payment_attempts_unclear_total", Help: "Attempts that ended without a known outcome."})
	unsettled = promauto.NewGauge(prometheus.GaugeOpts{Name: "goflow_payments_unsettled", Help: "Payments still open a minute after they were requested."})
)

// Store is the payment database.
type Store struct {
	payments *mongo.Collection
	outbox   *messaging.Outbox
	provider provider.Provider
	timeout  time.Duration
	wake     chan struct{}
	log      *slog.Logger
}

// record is a payment plus the origin its later events continue from.
type record struct {
	domain.Payment `bson:",inline"`
	Origin         messaging.Origin `bson:"origin"`
}

// New creates the indexes. The unique ones are what limits an order to one payment.
func New(ctx context.Context, db *mongo.Database, outbox *messaging.Outbox, p provider.Provider, providerTimeout time.Duration, log *slog.Logger) (*Store, error) {
	s := &Store{payments: db.Collection("payments"), outbox: outbox, provider: p, timeout: providerTimeout, wake: make(chan struct{}, 1), log: log}
	_, err := s.payments.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "orderId", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "idempotencyKey", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "nextAttemptAt", Value: 1}}, Options: options.Index().SetSparse(true)},
	})
	if err != nil {
		return nil, fmt.Errorf("payment indexes: %w", err)
	}
	return s, nil
}

func (s *Store) find(ctx context.Context, filter bson.M) (r record, err error) {
	err = s.payments.FindOne(ctx, filter).Decode(&r)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = domain.ErrNotFound
	}
	return r, err
}

// ByID finds a payment.
func (s *Store) ByID(ctx context.Context, id string) (domain.Payment, error) {
	r, err := s.find(ctx, bson.M{"_id": id})
	return r.Payment, err
}

// ByOrder finds the payment of an order.
func (s *Store) ByOrder(ctx context.Context, orderID string) (domain.Payment, error) {
	r, err := s.find(ctx, bson.M{"orderId": orderID})
	return r.Payment, err
}

func (s *Store) emit(ctx context.Context, p domain.Payment) error {
	eventType := map[domain.Status]string{domain.Succeeded: events.PaymentSucceeded, domain.Failed: events.PaymentFailed, domain.Refunded: events.PaymentRefunded}[p.Status]
	return s.outbox.Add(ctx, events.ForOrder(eventType, p.OrderID, events.PaymentPayload{
		OrderID: p.OrderID, PaymentID: p.ID, CustomerID: p.CustomerID, Amount: p.Amount, Currency: p.Currency, Reason: p.Reason}))
}

// Request records a payment to be made. For an order that already has one,
// nothing is charged; a settled outcome is announced again.
func (s *Store) Request(ctx context.Context, req domain.Request) (p domain.Payment, created bool, err error) {
	if err := req.Validate(); err != nil {
		return p, false, err
	}
	err = s.outbox.InTx(ctx, func(ctx context.Context) error {
		existing, err := s.find(ctx, bson.M{"$or": bson.A{bson.M{"orderId": req.OrderID}, bson.M{"idempotencyKey": req.IdempotencyKey}}})
		if err == nil {
			p, created = existing.Payment, false
			if !req.Matches(p) {
				return fmt.Errorf("%w: order %s or the idempotency key already has a different payment", domain.ErrConflict, req.OrderID)
			}
			if p.NextAttemptAt == nil {
				return s.emit(ctx, p)
			}
			return nil
		}
		if !errors.Is(err, domain.ErrNotFound) {
			return err
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		p, created = domain.Payment{ID: uuid.NewString(), OrderID: req.OrderID, CustomerID: req.CustomerID, Amount: req.Amount, Currency: req.Currency,
			Status: domain.Pending, IdempotencyKey: req.IdempotencyKey, NextAttemptAt: &now, CreatedAt: now, UpdatedAt: now}, true
		_, err = s.payments.InsertOne(ctx, record{p, messaging.OriginOf(ctx)})
		messaging.AfterCommit(ctx, func() { payments.WithLabelValues(string(domain.Pending)).Inc(); worker.Wake(s.wake) })
		return err
	})
	return p, created, err
}

// RequestRefund asks for a successful payment to be returned.
func (s *Store) RequestRefund(ctx context.Context, orderID string) error {
	return s.outbox.InTx(ctx, func(ctx context.Context) error {
		p, err := s.find(ctx, bson.M{"orderId": orderID})
		switch {
		case err != nil:
			return err
		case p.Status == domain.Refunded:
			return s.emit(ctx, p.Payment)
		case p.Status == domain.Failed:
			return fmt.Errorf("%w: the payment of order %s failed, so there is nothing to refund", domain.ErrConflict, orderID)
		case p.RefundRequested:
			return nil
		}
		_, err = s.payments.UpdateByID(ctx, p.ID, bson.M{"$set": bson.M{"refundRequested": true, "nextAttemptAt": time.Now(), "origin": messaging.OriginOf(ctx)}})
		messaging.AfterCommit(ctx, func() { worker.Wake(s.wake) })
		return err
	})
}

// Run settles open payments with several workers.
func (s *Store) Run(ctx context.Context) error {
	const workers = 8
	done := make(chan error, workers+1)
	for range workers {
		go func() {
			done <- worker.Loop(ctx, s.log, "payment settlement", 200*time.Millisecond, s.wake, s.SettleNext)
		}()
	}
	go func() {
		done <- worker.Loop(ctx, s.log, "unsettled payments", 5*time.Second, nil, func(ctx context.Context) (bool, error) {
			n, err := s.payments.CountDocuments(ctx, bson.M{"nextAttemptAt": bson.M{"$gt": time.Time{}}, "updatedAt": bson.M{"$lt": time.Now().Add(-time.Minute)}})
			unsettled.Set(float64(n))
			return false, err
		})
	}()
	for range workers + 1 {
		<-done
	}
	return nil
}

// SettleNext claims one due payment and takes it as far as the provider allows.
// The claim is a lease: if this process dies, the payment is due again later.
func (s *Store) SettleNext(ctx context.Context) (more bool, err error) {
	lease := 4*s.timeout + 10*time.Second
	var r record
	err = s.payments.FindOneAndUpdate(ctx, bson.M{"nextAttemptAt": bson.M{"$lte": time.Now()}},
		bson.M{"$set": bson.M{"nextAttemptAt": time.Now().Add(lease)}, "$inc": bson.M{"attempts": 1}},
		options.FindOneAndUpdate().SetSort(bson.D{{Key: "nextAttemptAt", Value: 1}}).SetReturnDocument(options.After)).Decode(&r)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// Finish even during shutdown: the provider may already have acted.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Origin.Context(ctx)), lease)
	defer cancel()
	ctx, span := observability.Start(ctx, "settle payment", trace.SpanKindInternal)
	p, err := s.settle(ctx, r.Payment)
	observability.End(span, err)
	if err != nil {
		unclear.Inc()
		retryIn := worker.Backoff(r.Attempts-1, 500*time.Millisecond, time.Minute)
		s.log.WarnContext(ctx, "payment outcome unknown; will ask the provider", "payment_id", p.ID, "order_id", p.OrderID, "attempt", r.Attempts, "retry_in", retryIn.String(), "error", err)
		_, err = s.payments.UpdateOne(ctx, claimed(r), bson.M{"$set": bson.M{"lastError": err.Error(), "nextAttemptAt": time.Now().Add(retryIn)}})
		return true, err
	}
	err = s.outbox.InTx(ctx, func(ctx context.Context) error {
		res, err := s.payments.UpdateOne(ctx, claimed(r), bson.M{
			"$set":   bson.M{"status": p.Status, "reason": p.Reason, "providerReference": p.ProviderReference, "updatedAt": time.Now()},
			"$unset": bson.M{"nextAttemptAt": "", "lastError": ""}})
		if err != nil {
			return err
		}
		if res.MatchedCount == 0 {
			return nil // changed meanwhile, for example by a refund request; it is due again
		}
		messaging.AfterCommit(ctx, func() { payments.WithLabelValues(string(p.Status)).Inc() })
		return s.emit(ctx, p)
	})
	if err == nil {
		s.log.InfoContext(ctx, "payment settled", "payment_id", p.ID, "order_id", p.OrderID, "status", p.Status, "correlation_id", r.Origin.CorrelationID)
	}
	return true, err
}

// claimed matches the payment only while nobody else has touched it.
func claimed(r record) bson.M {
	filter := bson.M{"_id": r.ID, "attempts": r.Attempts, "refundRequested": true}
	if !r.RefundRequested {
		filter["refundRequested"] = bson.M{"$ne": true}
	}
	return filter
}

func (s *Store) settle(ctx context.Context, p domain.Payment) (domain.Payment, error) {
	call := func(fn func(context.Context) (provider.Charge, error)) (provider.Charge, error) {
		ctx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		return fn(ctx)
	}
	charge := provider.Charge{State: provider.Unknown}
	var err error
	if p.Attempts > 1 {
		if charge, err = call(func(ctx context.Context) (provider.Charge, error) { return s.provider.Lookup(ctx, p.ID) }); err != nil {
			return p, fmt.Errorf("look up: %w", err)
		}
	}
	for {
		p.ProviderReference = charge.Reference
		switch charge.State {
		case provider.Unknown:
			charge, err = call(func(ctx context.Context) (provider.Charge, error) {
				return s.provider.Authorize(ctx, p.ID, p.Amount, p.Currency)
			})
			if err == nil && charge.State == provider.Unknown {
				err = errors.New("the provider returned no result")
			}
			if err != nil {
				return p, fmt.Errorf("authorize: %w", err)
			}
		case provider.Authorized:
			if p.Status == domain.Pending {
				p.Status = domain.Authorized
				if _, err := s.payments.UpdateByID(ctx, p.ID, bson.M{"$set": bson.M{"status": p.Status, "providerReference": p.ProviderReference, "updatedAt": time.Now()}}); err != nil {
					return p, err
				}
			}
			charge, err = call(func(ctx context.Context) (provider.Charge, error) { return s.provider.Capture(ctx, p.ID) })
			if err == nil && charge.State == provider.Authorized {
				err = errors.New("the provider did not capture")
			}
			if err != nil {
				return p, fmt.Errorf("capture: %w", err)
			}
		case provider.Captured:
			if !p.RefundRequested {
				p.Status = domain.Succeeded
				return p, nil
			}
			charge, err = call(func(ctx context.Context) (provider.Charge, error) { return s.provider.Refund(ctx, p.ID) })
			if err == nil && charge.State == provider.Captured {
				err = errors.New("the provider did not refund")
			}
			if err != nil {
				return p, fmt.Errorf("refund: %w", err)
			}
		case provider.Declined:
			p.Status, p.Reason = domain.Failed, charge.Reason
			return p, nil
		case provider.Refunded:
			p.Status = domain.Refunded
			return p, nil
		default:
			return p, fmt.Errorf("unknown provider state %q", charge.State)
		}
	}
}
