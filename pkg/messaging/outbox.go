package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"goflow/contracts/events"
	"goflow/pkg/observability"
	"goflow/pkg/worker"
)

const (
	outboxPoll      = 100 * time.Millisecond
	outboxBatch     = 200
	outboxRetention = 7 * 24 * time.Hour
	leaseDuration   = 10 * time.Second
)

// pendingIndex holds only unpublished records, so it stays small.
var pendingIndex = bson.D{{Key: "_id", Value: 1}, {Key: "pending", Value: 1}}

// outboxRecord is unpublished while pending is set, published once
// publishedAt is. A TTL index deletes published records after a week.
type outboxRecord struct {
	ID        string            `bson:"_id"` // event ID, time-ordered
	Type      string            `bson:"type"`
	Key       string            `bson:"key"`
	Value     []byte            `bson:"value"`
	Trace     map[string]string `bson:"trace,omitempty"`
	Attempts  int               `bson:"attempts"`
	LastError string            `bson:"lastError,omitempty"`
	CreatedAt time.Time         `bson:"createdAt"`
	Pending   bool              `bson:"pending,omitempty"`
}

// Outbox stores events in the service's database and publishes them to Kafka.
type Outbox struct {
	client   *mongo.Client
	records  *mongo.Collection
	leases   *mongo.Collection
	producer *kgo.Client
	service  string
	topic    string
	holder   string
	leasedTo time.Time
	wake     chan struct{}
	log      *slog.Logger
}

// NewOutbox prepares the outbox of service, which publishes only to topic.
func NewOutbox(ctx context.Context, db *mongo.Database, producer *kgo.Client, log *slog.Logger, service, topic string) (*Outbox, error) {
	o := &Outbox{
		client: db.Client(), records: db.Collection("outbox"), leases: db.Collection("leases"),
		producer: producer, service: service, topic: topic, holder: uuid.NewString(),
		wake: make(chan struct{}, 1), log: log,
	}
	_, err := o.records.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "publishedAt", Value: 1}}, Options: options.Index().SetExpireAfterSeconds(int32(outboxRetention.Seconds()))},
		{Keys: pendingIndex,
			Options: options.Index().SetPartialFilterExpression(bson.M{"pending": true})},
	})
	if err != nil {
		return nil, fmt.Errorf("outbox indexes: %w", err)
	}
	return o, nil
}

type hooksKey struct{}

// InTx runs fn in a transaction, joining the one ctx is already in. fn may run
// more than once and must leave side effects to AfterCommit.
func (o *Outbox) InTx(ctx context.Context, fn func(context.Context) error) error {
	if mongo.SessionFromContext(ctx) != nil {
		return fn(ctx)
	}
	var hooks []func()
	err := o.client.UseSession(ctx, func(ctx context.Context) error {
		_, err := mongo.SessionFromContext(ctx).WithTransaction(ctx, func(ctx context.Context) (any, error) {
			hooks = nil
			return nil, fn(context.WithValue(ctx, hooksKey{}, &hooks))
		})
		return err
	})
	if err != nil {
		return err
	}
	for _, hook := range hooks {
		hook()
	}
	return nil
}

// AfterCommit runs hook once the transaction of ctx has committed.
func AfterCommit(ctx context.Context, hook func()) {
	hooks := ctx.Value(hooksKey{}).(*[]func())
	*hooks = append(*hooks, hook)
}

// Add stores events in the transaction of ctx, to be published after it commits.
func (o *Outbox) Add(ctx context.Context, evs ...events.Event) error {
	if mongo.SessionFromContext(ctx) == nil {
		return errors.New("outbox: Add needs a transaction")
	}
	if len(evs) == 0 {
		return nil
	}
	origin := OriginOf(ctx)
	docs := make([]any, len(evs))
	for i, e := range evs {
		correlationID := origin.CorrelationID
		if correlationID == "" {
			correlationID = e.AggregateID
		}
		env, err := events.Wrap(e, o.service, correlationID, origin.CausationID)
		if err != nil {
			return err
		}
		value, err := json.Marshal(env)
		if err != nil {
			return err
		}
		docs[i] = outboxRecord{ID: env.EventID, Type: e.Type, Key: e.AggregateID, Value: value, Trace: origin.Trace,
			CreatedAt: env.Timestamp, Pending: true}
	}
	if _, err := o.records.InsertMany(ctx, docs); err != nil {
		return fmt.Errorf("outbox: %w", err)
	}
	AfterCommit(ctx, func() { worker.Wake(o.wake) })
	return nil
}

// Run publishes pending events until ctx ends.
func (o *Outbox) Run(ctx context.Context) error {
	go func() { _ = worker.Loop(ctx, o.log, "outbox backlog", 5*time.Second, nil, o.measure) }()
	err := worker.Loop(ctx, o.log, "outbox publisher", outboxPoll, o.wake, o.publish)
	release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_, _ = o.leases.DeleteOne(release, bson.M{"_id": "outbox", "holder": o.holder})
	return err
}

func (o *Outbox) measure(ctx context.Context) (bool, error) {
	n, err := o.records.CountDocuments(ctx, bson.M{"pending": true}, options.Count().SetHint(pendingIndex))
	if err == nil {
		outboxPending.Set(float64(n))
	}
	return false, err
}

// lead makes one instance the publisher at a time, which preserves the order of
// each key. If a lease lapses mid-publish the result is a duplicate, not a loss.
func (o *Outbox) lead(ctx context.Context) (bool, error) {
	now := time.Now()
	if now.Before(o.leasedTo.Add(-leaseDuration / 2)) {
		return true, nil
	}
	until := now.Add(leaseDuration)
	_, err := o.leases.UpdateOne(ctx,
		bson.M{"_id": "outbox", "$or": bson.A{bson.M{"holder": o.holder}, bson.M{"until": bson.M{"$lt": now}}}},
		bson.M{"$set": bson.M{"holder": o.holder, "until": until}}, options.UpdateOne().SetUpsert(true))
	if mongo.IsDuplicateKeyError(err) {
		return false, nil // someone else holds it
	}
	if err == nil {
		o.leasedTo = until
	}
	return err == nil, err
}

// publish sends the oldest pending events. Failed ones stay first in line, so no
// later event of the same order can overtake them; Run's loop does the backoff.
func (o *Outbox) publish(ctx context.Context) (more bool, err error) {
	if leader, err := o.lead(ctx); !leader {
		return false, err
	}
	cursor, err := o.records.Find(ctx, bson.M{"pending": true},
		options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(outboxBatch).SetHint(pendingIndex))
	if err != nil {
		return false, err
	}
	var pending []outboxRecord
	if err := cursor.All(ctx, &pending); err != nil || len(pending) == 0 {
		return false, err
	}

	records := make([]*kgo.Record, len(pending))
	spans := make([]trace.Span, len(pending))
	for i, p := range pending {
		spanCtx := Origin{Trace: p.Trace}.Context(ctx)
		spanCtx, spans[i] = observability.Start(spanCtx, "publish "+p.Type, trace.SpanKindProducer,
			attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", o.topic))
		records[i] = &kgo.Record{Topic: o.topic, Key: []byte(p.Key), Value: p.Value, Context: spanCtx}
		for k, v := range OriginOf(spanCtx).Trace {
			records[i].Headers = append(records[i].Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
	}
	// Not tied to ctx: at shutdown the outcome of this batch is still recorded.
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	outcome := make(map[*kgo.Record]error, len(records))
	for _, r := range o.producer.ProduceSync(saveCtx, records...) {
		outcome[r.Record] = r.Err
	}

	var done []string
	var failure error
	for i, p := range pending {
		err := outcome[records[i]]
		observability.End(spans[i], err)
		if err == nil {
			done = append(done, p.ID)
			published.WithLabelValues(p.Type, "ok").Inc()
			continue
		}
		published.WithLabelValues(p.Type, "error").Inc()
		failure = err
		if _, err := o.records.UpdateByID(saveCtx, p.ID, bson.M{
			"$inc": bson.M{"attempts": 1}, "$set": bson.M{"lastError": err.Error()}}); err != nil {
			return false, err
		}
	}
	if len(done) > 0 {
		if _, err := o.records.UpdateMany(saveCtx, bson.M{"_id": bson.M{"$in": done}}, bson.M{
			"$set": bson.M{"publishedAt": time.Now()}, "$unset": bson.M{"pending": "", "lastError": ""}}); err != nil {
			return false, err // they will be published again; consumers deduplicate
		}
	}
	return len(pending) == outboxBatch, failure
}
