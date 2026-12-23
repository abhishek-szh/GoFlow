// Package mongodb connects services to their database.
package mongodb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"goflow/pkg/observability"
	"goflow/pkg/worker"
)

// Connect opens the database named in uri. It waits up to a minute for the
// server, so that services may start before MongoDB does.
func Connect(ctx context.Context, log *slog.Logger, uri string) (*mongo.Database, error) {
	cs, err := connstring.ParseAndValidate(uri)
	if err != nil {
		return nil, errors.New("MONGO_URI is not a valid connection string") // err may contain the password
	}
	if cs.Database == "" {
		return nil, errors.New("MONGO_URI must name a database")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).
		SetServerSelectionTimeout(3 * time.Second).
		SetConnectTimeout(3 * time.Second).
		SetWriteConcern(writeconcern.Majority()).
		SetMonitor(tracing()))
	if err != nil {
		return nil, fmt.Errorf("mongodb: %w", err)
	}
	deadline := time.Now().Add(time.Minute)
	for attempt := 0; ; attempt++ {
		if err = client.Ping(ctx, readpref.Primary()); err == nil {
			return client.Database(cs.Database), nil
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			return nil, errors.Join(fmt.Errorf("mongodb: %w", err), Disconnect(client))
		}
		log.Warn("waiting for mongodb", "error", err)
		worker.Sleep(ctx, worker.Backoff(attempt, 250*time.Millisecond, 3*time.Second))
	}
}

// Disconnect closes the client within a few seconds.
func Disconnect(client *mongo.Client) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return client.Disconnect(ctx)
}

// Unavailable reports whether err means the database could not be reached or
// was changing primaries, as opposed to rejecting the operation.
func Unavailable(err error) bool {
	var selection topology.ServerSelectionError
	var labeled mongo.LabeledError
	return mongo.IsNetworkError(err) || mongo.IsTimeout(err) || errors.As(err, &selection) ||
		errors.Is(err, context.DeadlineExceeded) ||
		(errors.As(err, &labeled) && (labeled.HasErrorLabel("TransientTransactionError") || labeled.HasErrorLabel("RetryableWriteError") ||
			labeled.HasErrorLabel("UnknownTransactionCommitResult")))
}

// tracing records a span per command. Commands without a parent span, such as
// idle polling, are skipped.
func tracing() *event.CommandMonitor {
	var spans sync.Map
	end := func(connection string, request int64, err error) {
		if span, ok := spans.LoadAndDelete(fmt.Sprint(connection, request)); ok {
			observability.End(span.(trace.Span), err)
		}
	}
	return &event.CommandMonitor{
		Started: func(ctx context.Context, e *event.CommandStartedEvent) {
			if !trace.SpanContextFromContext(ctx).IsValid() {
				return
			}
			_, span := observability.Start(ctx, "mongodb "+e.CommandName, trace.SpanKindClient,
				attribute.String("db.system", "mongodb"), attribute.String("db.namespace", e.DatabaseName))
			spans.Store(fmt.Sprint(e.ConnectionID, e.RequestID), span)
		},
		Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) { end(e.ConnectionID, e.RequestID, nil) },
		Failed:    func(_ context.Context, e *event.CommandFailedEvent) { end(e.ConnectionID, e.RequestID, e.Failure) },
	}
}
