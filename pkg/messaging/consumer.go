package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"goflow/contracts/events"
	"goflow/pkg/mongodb"
	"goflow/pkg/observability"
	"goflow/pkg/worker"
)

const (
	maxAttempts    = 5
	attemptTimeout = 15 * time.Second
	// Longer than Kafka's 7-day retention, so a redelivered event is always recognised.
	inboxRetention = 30 * 24 * time.Hour
)

// Headers added to dead letters.
const (
	HeaderTopic    = "goflow-dlq-topic"
	HeaderGroup    = "goflow-dlq-group"
	HeaderError    = "goflow-dlq-error"
	HeaderAttempts = "goflow-dlq-attempts"
	HeaderFailedAt = "goflow-dlq-failed-at"
	HeaderSource   = "goflow-dlq-source" // topic/partition/offset
)

// Handler processes one event inside a transaction that also records the event
// as processed. It may run more than once and must do all its work through ctx.
type Handler func(ctx context.Context, e events.Envelope) error

type permanentError struct{ error }

func (e permanentError) Unwrap() error { return e.error }

// Permanent marks an error that no retry can fix. The event is dead-lettered.
func Permanent(err error) error { return permanentError{err} }

// Handle adapts a function taking a decoded payload.
func Handle[P any](fn func(context.Context, P) error) Handler {
	return func(ctx context.Context, e events.Envelope) error {
		var p P
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return Permanent(fmt.Errorf("decode %s payload: %w", e.EventType, err))
		}
		return fn(ctx, p)
	}
}

// Consumer reads topics as one consumer group and applies each event once.
type Consumer struct {
	client   *kgo.Client
	producer *kgo.Client
	inbox    *mongo.Collection
	outbox   *Outbox
	handlers map[string]Handler
	group    string
	dlq      string
	log      *slog.Logger
}

// ConsumerConfig configures NewConsumer. DeadLetterTopic defaults to the shared one.
type ConsumerConfig struct {
	Brokers         []string
	Group           string
	Topics          []string
	DeadLetterTopic string
	Handlers        map[string]Handler
}

// NewConsumer joins the group. Events of types without a handler are skipped.
func NewConsumer(ctx context.Context, cfg ConsumerConfig, db *mongo.Database, outbox *Outbox, producer *kgo.Client, log *slog.Logger) (*Consumer, error) {
	inbox := db.Collection("inbox")
	if _, err := inbox.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "processedAt", Value: 1}},
		Options: options.Index().SetExpireAfterSeconds(int32(inboxRetention.Seconds()))}); err != nil {
		return nil, fmt.Errorf("inbox indexes: %w", err)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AutoCommitMarks(),
		kgo.AutoCommitInterval(time.Second),
		kgo.SessionTimeout(15*time.Second),
	)
	if err != nil {
		return nil, err
	}
	if cfg.DeadLetterTopic == "" {
		cfg.DeadLetterTopic = events.DeadLetterTopic
	}
	return &Consumer{client: client, producer: producer, inbox: inbox, outbox: outbox,
		handlers: cfg.Handlers, group: cfg.Group, dlq: cfg.DeadLetterTopic, log: log}, nil
}

// Run consumes until ctx ends. Every partition works through its own batch in
// order and is paused meanwhile, so a slow one never holds up the others.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.client.Close()
	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := c.client.CommitMarkedOffsets(ctx); err != nil {
			c.log.Warn("offset commit failed; the inbox will skip redelivered events", "error", err)
		}
	}()
	go func() { _ = worker.Loop(ctx, c.log, "consumer lag", 5*time.Second, nil, lagLoop(c.client, c.group)) }()
	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.log.Error("fetch failed", "topic", topic, "partition", partition, "error", err)
			worker.Sleep(ctx, time.Second)
		})
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}
			partition := map[string][]int32{p.Topic: {p.Partition}}
			c.client.PauseFetchPartitions(partition)
			wg.Go(func() {
				defer c.client.ResumeFetchPartitions(partition)
				for _, r := range p.Records {
					if !c.process(ctx, r) {
						return
					}
					c.client.MarkCommitRecords(r) // committed once a second
				}
			})
		})
	}
}

var errDuplicate = errors.New("event already processed")

// process returns false only when ctx ended before the record was settled.
func (c *Consumer) process(ctx context.Context, r *kgo.Record) bool {
	env, err := events.Parse(r.Value)
	if err != nil {
		return c.deadLetter(ctx, r, "unknown", 1, err)
	}
	handler, ok := c.handlers[env.EventType]
	if !ok {
		return true
	}

	headers := map[string]string{}
	for _, h := range r.Headers {
		headers[h.Key] = string(h.Value)
	}
	ctx = Origin{CorrelationID: env.CorrelationID, CausationID: env.EventID, Trace: headers}.Context(ctx)
	ctx, span := observability.Start(ctx, "process "+env.EventType, trace.SpanKindConsumer,
		attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", r.Topic),
		attribute.String("messaging.consumer.group.name", c.group))
	defer func() { observability.End(span, err) }()
	log := c.log.With("event_id", env.EventID, "event_type", env.EventType, "aggregate_id", env.AggregateID, "correlation_id", env.CorrelationID)

	for attempt := 1; ; {
		err = c.once(ctx, env, handler)
		switch {
		case err == nil:
			consumed.WithLabelValues(env.EventType, "processed").Inc()
			log.InfoContext(ctx, "event processed")
			return true
		case errors.Is(err, errDuplicate):
			err = nil
			consumed.WithLabelValues(env.EventType, "duplicate").Inc()
			log.InfoContext(ctx, "duplicate event skipped")
			return true
		case ctx.Err() != nil:
			return false
		}
		var permanent permanentError
		// An unreachable database says nothing about the event, so it waits
		// instead of using up attempts. This pauses the partition: backpressure.
		if !mongodb.Unavailable(err) {
			if errors.As(err, &permanent) || attempt >= maxAttempts {
				return c.deadLetter(ctx, r, env.EventType, attempt, err)
			}
			attempt++
		}
		retries.WithLabelValues(env.EventType).Inc()
		delay := worker.Backoff(attempt-1, 200*time.Millisecond, 5*time.Second)
		log.WarnContext(ctx, "event processing failed; will retry", "attempt", attempt, "retry_in", delay.String(), "error", err)
		worker.Sleep(ctx, delay)
	}
}

func (c *Consumer) once(ctx context.Context, env events.Envelope, handler Handler) error {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	return c.outbox.InTx(ctx, func(ctx context.Context) error {
		_, err := c.inbox.InsertOne(ctx, bson.M{"_id": env.EventID, "type": env.EventType, "aggregateId": env.AggregateID, "processedAt": time.Now()})
		if mongo.IsDuplicateKeyError(err) {
			return errDuplicate
		}
		if err != nil {
			return err
		}
		return handler(ctx, env)
	})
}

// deadLetter keeps trying until Kafka confirms, so an event is never dropped.
func (c *Consumer) deadLetter(ctx context.Context, r *kgo.Record, eventType string, attempts int, cause error) bool {
	c.log.ErrorContext(ctx, "event dead-lettered", "event_type", eventType, "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "attempts", attempts, "error", cause)
	header := func(k, v string) kgo.RecordHeader { return kgo.RecordHeader{Key: k, Value: []byte(v)} }
	letter := &kgo.Record{Topic: c.dlq, Key: r.Key, Value: r.Value, Headers: []kgo.RecordHeader{
		header(HeaderTopic, r.Topic), header(HeaderGroup, c.group), header(HeaderError, cause.Error()),
		header(HeaderAttempts, strconv.Itoa(attempts)), header(HeaderFailedAt, time.Now().UTC().Format(time.RFC3339)),
		header(HeaderSource, fmt.Sprintf("%s/%d/%d", r.Topic, r.Partition, r.Offset)),
	}}
	for attempt := 0; ctx.Err() == nil; attempt++ {
		err := c.producer.ProduceSync(ctx, letter).FirstErr()
		if err == nil {
			consumed.WithLabelValues(eventType, "dead_lettered").Inc()
			return true
		}
		c.log.ErrorContext(ctx, "dead letter not written; will retry", "error", err)
		worker.Sleep(ctx, worker.Backoff(attempt, time.Second, 10*time.Second))
	}
	return false
}
