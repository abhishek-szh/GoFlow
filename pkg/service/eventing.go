package service

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/pkg/messaging"
	"goflow/pkg/mongodb"
)

// Dependencies says where an event-driven service keeps its data.
type Dependencies struct {
	Service  string // also its Kafka consumer group: goflow-<service>
	MongoURI string
	Brokers  []string
	Topic    string // the only topic it publishes to
}

// Base is the database and messaging of an event-driven service.
type Base struct {
	DB     *mongo.Database
	Outbox *messaging.Outbox

	deps     Dependencies
	producer *kgo.Client
}

// Connect opens the database, starts the outbox publisher and registers health
// checks. Kafka is optional for readiness: without it events wait in the outbox.
func Connect(ctx context.Context, a *App, deps Dependencies) (*Base, error) {
	db, err := mongodb.Connect(ctx, a.Log, deps.MongoURI)
	if err != nil {
		return nil, err
	}
	a.OnClose(func() { _ = mongodb.Disconnect(db.Client()) })
	a.Check("mongodb", true, func(ctx context.Context) error { return db.Client().Ping(ctx, nil) })
	producer, err := messaging.NewProducer(deps.Brokers)
	if err != nil {
		return nil, err
	}
	a.OnClose(producer.Close)
	a.Check("kafka", false, producer.Ping)
	outbox, err := messaging.NewOutbox(ctx, db, producer, a.Log, deps.Service, deps.Topic)
	if err != nil {
		return nil, err
	}
	a.Go(outbox.Run)
	return &Base{DB: db, Outbox: outbox, deps: deps, producer: producer}, nil
}

// Consume handles events from topics in the background.
func (b *Base) Consume(ctx context.Context, a *App, handlers map[string]messaging.Handler, topics ...string) error {
	consumer, err := messaging.NewConsumer(ctx, messaging.ConsumerConfig{Brokers: b.deps.Brokers, Group: "goflow-" + b.deps.Service,
		Topics: topics, Handlers: handlers}, b.DB, b.Outbox, b.producer, a.Log)
	if err != nil {
		return err
	}
	a.Go(consumer.Run)
	return nil
}
