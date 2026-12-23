//go:build integration

package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"goflow/contracts/events"
	"goflow/pkg/testkit"
)

type fixture struct {
	db         *mongo.Database
	producer   *kgo.Client
	topic, dlq string
	outbox     *Outbox
	effects    *mongo.Collection
}

func setup(t *testing.T) *fixture {
	t.Parallel()
	f := &fixture{db: testkit.Mongo(t), topic: testkit.Topic(t), dlq: testkit.Topic(t)}
	f.producer = producer(t, testkit.Broker)
	f.outbox = f.newOutbox(t, f.producer)
	f.effects = f.db.Collection("effects")
	return f
}

func producer(t *testing.T, broker string) *kgo.Client {
	p, err := NewProducer([]string{broker})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func (f *fixture) newOutbox(t *testing.T, p *kgo.Client) *Outbox {
	o, err := NewOutbox(testkit.Context(t), f.db, p, testkit.Log(), "order", f.topic)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// start runs a task and returns a function that stops it and waits.
func start(t *testing.T, run func(context.Context) error) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = run(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return stop
}

func (f *fixture) consume(t *testing.T, h Handler) (stop func()) {
	c, err := NewConsumer(testkit.Context(t), ConsumerConfig{Brokers: []string{testkit.Broker}, Group: "g-" + f.topic,
		Topics: []string{f.topic}, DeadLetterTopic: f.dlq, Handlers: map[string]Handler{events.OrderConfirmed: h}}, f.db, f.outbox, f.producer, testkit.Log())
	if err != nil {
		t.Fatal(err)
	}
	return start(t, c.Run)
}

func (f *fixture) add(t *testing.T, ids ...string) {
	t.Helper()
	err := f.outbox.InTx(testkit.Context(t), func(ctx context.Context) error {
		for _, id := range ids {
			if err := f.outbox.Add(ctx, events.ForOrder(events.OrderConfirmed, id, events.OrderReferencePayload{OrderID: id})); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// record is a handler whose business effect is one document per call.
func (f *fixture) record(ctx context.Context, e events.Envelope) error {
	_, err := f.effects.InsertOne(ctx, bson.M{"order": e.AggregateID, "event": e.EventID, "correlation": e.CorrelationID})
	return err
}

func (f *fixture) count(t *testing.T, c *mongo.Collection, filter bson.M) int64 {
	t.Helper()
	n, err := c.CountDocuments(testkit.Context(t), filter)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *fixture) deadLetters(t *testing.T, want int) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(testkit.Broker), kgo.ConsumeTopics(f.dlq), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var got []*kgo.Record
	for ctx := testkit.Context(t); len(got) < want; {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("%d dead letters, want %d", len(got), want)
		}
		got = append(got, fetches.Records()...)
	}
	return got
}

func headers(r *kgo.Record) map[string]string {
	m := map[string]string{}
	for _, h := range r.Headers {
		m[h.Key] = string(h.Value)
	}
	return m
}

func TestOutboxIsAtomicWithTheBusinessChange(t *testing.T) {
	f := setup(t)
	ctx, abort := testkit.Context(t), errors.New("abort")
	hookRan := false
	err := f.outbox.InTx(ctx, func(ctx context.Context) error {
		if _, err := f.effects.InsertOne(ctx, bson.M{"x": 1}); err != nil {
			return err
		}
		if err := f.outbox.Add(ctx, events.ForOrder(events.OrderConfirmed, "o", struct{}{})); err != nil {
			return err
		}
		AfterCommit(ctx, func() { hookRan = true })
		return abort
	})
	if !errors.Is(err, abort) || hookRan {
		t.Fatalf("err %v, hook ran: %v", err, hookRan)
	}
	if n := f.count(t, f.effects, bson.M{}) + f.count(t, f.outbox.records, bson.M{}); n != 0 {
		t.Errorf("%d documents survived the rollback", n)
	}
	if err := f.outbox.Add(ctx, events.ForOrder("X", "o", nil)); err == nil {
		t.Error("Add worked outside a transaction")
	}
}

func TestEventsFlowInOrderPerKey(t *testing.T) {
	f := setup(t)
	var mu sync.Mutex
	seen := map[string][]string{}
	f.consume(t, func(ctx context.Context, e events.Envelope) error {
		mu.Lock()
		seen[e.AggregateID] = append(seen[e.AggregateID], e.EventID)
		mu.Unlock()
		return f.record(ctx, e)
	})
	start(t, f.outbox.Run)
	for range 20 {
		f.add(t, "a", "b", "c")
	}
	testkit.Eventually(t, "60 effects", 30*time.Second, func() bool { return f.count(t, f.effects, bson.M{}) == 60 })
	mu.Lock()
	defer mu.Unlock()
	for key, ids := range seen {
		for i := 1; i < len(ids); i++ {
			if ids[i] < ids[i-1] {
				t.Errorf("events of %s out of order", key)
			}
		}
	}
	testkit.Eventually(t, "the outbox drains", 5*time.Second, func() bool { return f.count(t, f.outbox.records, bson.M{"publishedAt": nil}) == 0 })
}

func TestOutboxSurvivesKafkaOutageAndRestart(t *testing.T) {
	f := setup(t)
	f.consume(t, f.record)
	f.add(t, "a")
	broken, err := kgo.NewClient(kgo.SeedBrokers("localhost:1"), kgo.RecordDeliveryTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer broken.Close()
	stop := start(t, f.newOutbox(t, broken).Run)
	testkit.Eventually(t, "a failed attempt is recorded", 20*time.Second, func() bool {
		return f.count(t, f.outbox.records, bson.M{"attempts": bson.M{"$gt": 0}, "lastError": bson.M{"$exists": true}}) == 1
	})
	stop()
	start(t, f.newOutbox(t, f.producer).Run)
	testkit.Eventually(t, "the event arrives", 20*time.Second, func() bool { return f.count(t, f.effects, bson.M{}) == 1 })
}

func TestFailedEventIsNotOvertaken(t *testing.T) {
	f := setup(t)
	var mu sync.Mutex
	var ids []string
	f.consume(t, func(_ context.Context, e events.Envelope) error {
		mu.Lock()
		defer mu.Unlock()
		ids = append(ids, e.EventID)
		return nil
	})
	f.add(t, "a")
	broken, err := kgo.NewClient(kgo.SeedBrokers("localhost:1"), kgo.RecordDeliveryTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer broken.Close()
	down := f.newOutbox(t, broken)
	if _, err := down.publish(testkit.Context(t)); err == nil {
		t.Fatal("published without Kafka")
	}
	if _, err := f.outbox.leases.DeleteMany(testkit.Context(t), bson.M{}); err != nil {
		t.Fatal(err)
	}
	f.add(t, "a") // Kafka is back
	start(t, f.outbox.Run)
	testkit.Eventually(t, "both arrive", 20*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(ids) == 2 })
	if ids[0] > ids[1] {
		t.Error("the second event overtook the first")
	}
}

func TestOnlyOneInstancePublishes(t *testing.T) {
	f := setup(t)
	ctx := testkit.Context(t)
	second := f.newOutbox(t, f.producer)
	first, err := f.outbox.lead(ctx)
	if err != nil || !first {
		t.Fatal(first, err)
	}
	if ok, err := second.lead(ctx); ok || err != nil {
		t.Fatalf("two leaders: %v, %v", ok, err)
	}
	// The first instance crashed and its lease ran out.
	if _, err := f.outbox.leases.UpdateByID(ctx, "outbox", bson.M{"$set": bson.M{"until": time.Now().Add(-time.Second)}}); err != nil {
		t.Fatal(err)
	}
	if ok, err := second.lead(ctx); !ok || err != nil {
		t.Fatalf("no failover: %v, %v", ok, err)
	}
}

func TestDuplicateDeliveryHasOneEffect(t *testing.T) {
	f := setup(t)
	env, err := events.Wrap(events.ForOrder(events.OrderConfirmed, "a", struct{}{}), "order", "corr", "")
	if err != nil {
		t.Fatal(err)
	}
	value := fmt.Appendf(nil, `{"eventId":%q,"eventType":%q,"eventVersion":1,"aggregateId":"a","aggregateType":"order","correlationId":"corr","timestamp":"2026-01-01T00:00:00Z","producer":"order","payload":{}}`, env.EventID, env.EventType)
	var records []*kgo.Record
	for i := range 9 { // spread over all partitions, so also concurrently
		records = append(records, &kgo.Record{Topic: f.topic, Key: fmt.Append(nil, i), Value: value})
	}
	if err := f.producer.ProduceSync(testkit.Context(t), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	stop := f.consume(t, f.record)
	testkit.Eventually(t, "one effect", 20*time.Second, func() bool { return f.count(t, f.effects, bson.M{}) == 1 })
	f.add(t, "marker-1", "marker-2", "marker-3", "marker-4", "marker-5", "marker-6")
	start(t, f.outbox.Run)
	testkit.Eventually(t, "later events", 20*time.Second, func() bool { return f.count(t, f.effects, bson.M{"order": bson.M{"$ne": "a"}}) == 6 })
	stop()
	if n := f.count(t, f.effects, bson.M{"order": "a", "correlation": "corr"}); n != 1 {
		t.Errorf("%d effects of one event", n)
	}
}

func TestCrashBeforeCommitIsRetriedByTheNextInstance(t *testing.T) {
	f := setup(t)
	f.add(t, "a")
	start(t, f.outbox.Run)
	entered := make(chan struct{})
	stop := f.consume(t, func(ctx context.Context, e events.Envelope) error {
		if err := f.record(ctx, e); err != nil {
			return err
		}
		close(entered)
		<-ctx.Done() // the process dies with the transaction open
		return ctx.Err()
	})
	<-entered
	stop()
	if n := f.count(t, f.effects, bson.M{}); n != 0 {
		t.Fatalf("%d effects from an unfinished transaction", n)
	}
	f.consume(t, f.record)
	testkit.Eventually(t, "the event is processed", 30*time.Second, func() bool { return f.count(t, f.effects, bson.M{}) == 1 })
}

func TestRetriesThenDeadLetters(t *testing.T) {
	f := setup(t)
	var mu sync.Mutex
	attempts := map[string]int{}
	f.consume(t, func(ctx context.Context, e events.Envelope) error {
		mu.Lock()
		attempts[e.AggregateID]++
		n := attempts[e.AggregateID]
		mu.Unlock()
		if err := f.record(ctx, e); err != nil {
			return err
		}
		switch {
		case e.AggregateID == "flaky" && n < 3, e.AggregateID == "broken":
			return errors.New("transient")
		case e.AggregateID == "invalid":
			return Permanent(errors.New("nonsense"))
		}
		return nil
	})
	start(t, f.outbox.Run)
	f.add(t, "flaky", "broken", "invalid", "fine")
	if err := f.producer.ProduceSync(testkit.Context(t), &kgo.Record{Topic: f.topic, Value: []byte("not json")}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	letters := map[string]map[string]string{}
	for _, r := range f.deadLetters(t, 3) {
		letters[string(r.Key)] = headers(r)
	}
	testkit.Eventually(t, "the good events are processed", 20*time.Second, func() bool { return f.count(t, f.effects, bson.M{}) == 2 })
	mu.Lock()
	defer mu.Unlock()
	if attempts["flaky"] != 3 || attempts["broken"] != maxAttempts || attempts["invalid"] != 1 {
		t.Errorf("attempts: %v", attempts)
	}
	if h := letters["broken"]; h[HeaderTopic] != f.topic || h[HeaderError] != "transient" || h[HeaderAttempts] != "5" || h[HeaderFailedAt] == "" {
		t.Errorf("failure metadata: %v", h)
	}
	if letters["invalid"] == nil || letters[""] == nil {
		t.Errorf("missing dead letters: %v", letters)
	}
}

func TestOriginSurvivesStorage(t *testing.T) {
	ctx := WithCause(context.Background(), "corr", "cause")
	got := OriginOf(OriginOf(ctx).Context(context.Background()))
	if got.CorrelationID != "corr" || got.CausationID != "cause" {
		t.Errorf("got %+v", got)
	}
}

// With a backlog, one partition must not keep the others waiting.
func TestPartitionsShareTheWorkUnderBacklog(t *testing.T) {
	f := setup(t)
	const partitions, perPartition = 3, 600
	for p := range int32(partitions) {
		var records []*kgo.Record
		for i := range perPartition {
			env, err := events.Wrap(events.ForOrder(events.OrderConfirmed, fmt.Sprint(p, "-", i), struct{}{}), "order", "corr", "")
			if err != nil {
				t.Fatal(err)
			}
			value, _ := json.Marshal(env)
			records = append(records, &kgo.Record{Topic: f.topic, Partition: p, Value: value})
		}
		client, err := kgo.NewClient(kgo.SeedBrokers(testkit.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
		if err != nil {
			t.Fatal(err)
		}
		if err := client.ProduceSync(testkit.Context(t), records...).FirstErr(); err != nil {
			t.Fatal(err)
		}
		client.Close()
	}
	var mu sync.Mutex
	total, handled := 0, map[string]int{}
	early := map[string]int{} // state after the first 300 of 1800 events
	f.consume(t, func(_ context.Context, e events.Envelope) error {
		mu.Lock()
		defer mu.Unlock()
		total++
		handled[e.AggregateID[:1]]++
		if total == 300 {
			early = maps.Clone(handled)
		}
		return nil
	})
	testkit.Eventually(t, "the first 300 events are done", 40*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return total >= 300 })
	for p := range partitions {
		if n := early[fmt.Sprint(p)]; n < 50 {
			t.Errorf("partition %d got %d of the first 300 events: %v", p, n, early)
		}
	}
}
