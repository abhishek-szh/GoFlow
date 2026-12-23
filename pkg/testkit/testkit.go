// Package testkit gives integration tests isolated databases and topics on the
// real infrastructure started by make up.
package testkit

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"goflow/pkg/mongodb"
)

// Broker is Kafka's address for programs on the host.
const Broker = "localhost:29092"

// Env returns a variable from .env.
func Env(t testing.TB, key string) string {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		t.Fatalf("%s is not set; run through make", key)
	}
	return v
}

// Log discards everything.
func Log() *slog.Logger { return slog.New(slog.DiscardHandler) }

// Context ends with the test or after a minute.
func Context(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// Mongo creates a database that is dropped after the test.
func Mongo(t testing.TB) *mongo.Database {
	t.Helper()
	uri := fmt.Sprintf("mongodb://root:%s@localhost:27017/test_%s?directConnection=true&authSource=admin", Env(t, "MONGO_ROOT_PASSWORD"), bson.NewObjectID().Hex())
	db, err := mongodb.Connect(Context(t), Log(), uri)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Drop(context.Background()); err != nil {
			t.Errorf("drop test database: %v", err)
		}
		_ = mongodb.Disconnect(db.Client())
	})
	return db
}

// Topic creates a topic that is deleted after the test.
func Topic(t testing.TB) string {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(Broker))
	if err != nil {
		t.Fatal(err)
	}
	admin := kadm.NewClient(client)
	topic := "test-" + bson.NewObjectID().Hex()
	if _, err := admin.CreateTopic(Context(t), 3, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.DeleteTopic(context.Background(), topic)
		client.Close()
	})
	return topic
}

// Eventually polls until ok returns true.
func Eventually(t testing.TB, what string, timeout time.Duration, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", strings.TrimSpace(what))
		}
	}
}

// Together runs fn n times at once and waits for all of them.
func Together(n int, fn func(i int)) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { <-start; fn(i) })
	}
	close(start)
	wg.Wait()
}

// EventTypes returns the types in the outbox of db, oldest first.
func EventTypes(t testing.TB, db *mongo.Database) []string {
	t.Helper()
	cursor, err := db.Collection("outbox").Find(Context(t), bson.M{}, options.Find().SetSort(bson.M{"_id": 1}))
	if err != nil {
		t.Fatal(err)
	}
	var docs []struct{ Type string }
	if err := cursor.All(Context(t), &docs); err != nil {
		t.Fatal(err)
	}
	types := make([]string, len(docs))
	for i, d := range docs {
		types[i] = d.Type
	}
	return types
}
