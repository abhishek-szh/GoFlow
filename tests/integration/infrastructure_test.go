//go:build integration

// Package integration tests GoFlow against the real Docker Compose infrastructure.
package integration

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var services = []string{"gateway", "order", "inventory", "payment", "notification"}

func env(t *testing.T, key string) string {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		t.Fatalf("%s is not set; run through make integration-test", key)
	}
	return v
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// connectAs logs in with the credentials of one service.
func connectAs(t *testing.T, service string) *mongo.Client {
	t.Helper()
	uri := fmt.Sprintf("mongodb://%s:%s@localhost:27017/goflow_%s?directConnection=true",
		service, env(t, "MONGO_"+strings.ToUpper(service)+"_PASSWORD"), service)
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	return client
}

// The outbox pattern relies on multi-document transactions, which MongoDB only
// supports on a replica set.
func TestMongoTransactions(t *testing.T) {
	for _, service := range services {
		t.Run(service, func(t *testing.T) {
			t.Parallel()
			ctx := testContext(t)
			client := connectAs(t, service)
			id := bson.NewObjectID()
			a, b := client.Database("goflow_"+service).Collection("smoke_a"), client.Database("goflow_"+service).Collection("smoke_b")
			t.Cleanup(func() {
				_, _ = a.DeleteOne(context.Background(), bson.M{"_id": id})
				_, _ = b.DeleteOne(context.Background(), bson.M{"_id": id})
			})
			write := func(fail error) error {
				return client.UseSession(ctx, func(ctx context.Context) error {
					_, err := mongo.SessionFromContext(ctx).WithTransaction(ctx, func(ctx context.Context) (any, error) {
						if _, err := a.InsertOne(ctx, bson.M{"_id": id}); err != nil {
							return nil, err
						}
						if _, err := b.InsertOne(ctx, bson.M{"_id": id}); err != nil {
							return nil, err
						}
						return nil, fail
					})
					return err
				})
			}
			count := func() (n int64) {
				for _, c := range []*mongo.Collection{a, b} {
					m, err := c.CountDocuments(ctx, bson.M{"_id": id})
					if err != nil {
						t.Fatal(err)
					}
					n += m
				}
				return n
			}

			abort := errors.New("abort")
			if err := write(abort); !errors.Is(err, abort) {
				t.Fatalf("got %v, want the abort error", err)
			}
			if n := count(); n != 0 {
				t.Fatalf("%d documents survived the rollback", n)
			}
			if err := write(nil); err != nil {
				t.Fatal(err)
			}
			if n := count(); n != 2 {
				t.Fatalf("%d documents committed, want 2", n)
			}
		})
	}
}

func TestMongoServiceIsolation(t *testing.T) {
	const unauthorized = 13
	for _, service := range services {
		t.Run(service, func(t *testing.T) {
			t.Parallel()
			ctx := testContext(t)
			client := connectAs(t, service)
			for _, other := range services {
				if other == service {
					continue
				}
				c := client.Database("goflow_" + other).Collection("smoke")
				var srvErr mongo.ServerError
				if err := c.FindOne(ctx, bson.M{}).Err(); !errors.As(err, &srvErr) || !srvErr.HasErrorCode(unauthorized) {
					t.Errorf("read of %s: got %v, want unauthorized", other, err)
				}
				if _, err := c.InsertOne(ctx, bson.M{}); !errors.As(err, &srvErr) || !srvErr.HasErrorCode(unauthorized) {
					t.Errorf("write to %s: got %v, want unauthorized", other, err)
				}
			}
		})
	}
}

func TestKafkaRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := testContext(t)
	topic := fmt.Sprintf("smoke-%d", time.Now().UnixNano())
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:29092"), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	if _, err := admin.CreateTopic(ctx, 3, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.DeleteTopic(context.Background(), topic) })

	if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte("k"), Value: []byte("v")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	fetches := client.PollFetches(ctx)
	if err := fetches.Err(); err != nil {
		t.Fatal(err)
	}
	if got := fetches.Records(); len(got) != 1 || string(got[0].Value) != "v" {
		t.Fatalf("got %v, want the one record produced", got)
	}
}

// A mistyped topic must fail instead of silently creating a new one.
func TestKafkaDoesNotAutoCreateTopics(t *testing.T) {
	t.Parallel()
	ctx := testContext(t)
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:29092"), kgo.AllowAutoTopicCreation(), kgo.UnknownTopicRetries(1))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.ProduceSync(ctx, &kgo.Record{Topic: "smoke-missing", Value: []byte("v")}).FirstErr(); err == nil {
		t.Error("produced to a topic that should not exist")
	}
}

func TestRedis(t *testing.T) {
	t.Parallel()
	ctx := testContext(t)
	client := redis.NewClient(&redis.Options{Addr: "localhost:6379", Password: env(t, "REDIS_PASSWORD")})
	defer func() { _ = client.Close() }()
	if err := client.Set(ctx, "smoke", "v", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if got, err := client.GetDel(ctx, "smoke").Result(); err != nil || got != "v" {
		t.Fatalf("got %q, %v", got, err)
	}

	anonymous := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	defer func() { _ = anonymous.Close() }()
	if err := anonymous.Ping(ctx).Err(); err == nil {
		t.Error("redis accepted a client without a password")
	}
}

func TestMonitoring(t *testing.T) {
	basicAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:"+env(t, "GRAFANA_ADMIN_PASSWORD")))
	tests := map[string]struct{ url, auth, want string }{
		"prometheus scrapes itself":  {"http://localhost:9090/api/v1/query?query=up%7Bjob%3D%22prometheus%22%7D%3D%3D1", "", `"job":"prometheus"`},
		"grafana reaches prometheus": {"http://localhost:3000/api/datasources/uid/prometheus/health", basicAuth, `"status":"OK"`},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := testContext(t)
			var last string
			// The first scrape happens some seconds after startup.
			for ctx.Err() == nil {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, tt.url, nil)
				if err != nil {
					t.Fatal(err)
				}
				if tt.auth != "" {
					req.Header.Set("Authorization", tt.auth)
				}
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					last = err.Error()
				} else {
					body, _ := io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					last = resp.Status + " " + string(body)
					if resp.StatusCode == http.StatusOK && strings.Contains(last, tt.want) {
						return
					}
				}
				time.Sleep(500 * time.Millisecond)
			}
			t.Fatalf("no %s in the last response: %s", tt.want, last)
		})
	}
}
