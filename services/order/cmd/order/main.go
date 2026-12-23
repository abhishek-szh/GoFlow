// Command order runs the GoFlow order service, which also orchestrates the saga.
package main

import (
	"context"
	"time"

	"goflow/contracts/events"
	"goflow/pkg/auth"
	"goflow/pkg/cache"
	"goflow/pkg/config"
	"goflow/pkg/messaging"
	"goflow/pkg/service"
	"goflow/pkg/worker"
	"goflow/services/order/internal/api"
	"goflow/services/order/internal/app"
	"goflow/services/order/internal/catalog"
	"goflow/services/order/internal/store"
)

func main() { service.Main("order", 8081, 9181, setup) }

func setup(ctx context.Context, a *service.App) error {
	mongoURI := a.Env.Required("MONGO_URI")
	brokers := a.Env.List("KAFKA_BROKERS", "localhost:29092")
	redisAddr, redisPassword := a.Env.String("REDIS_ADDR", "localhost:6379"), a.Env.Required("REDIS_PASSWORD")
	verifier := config.Parse(a.Env, "AUTH_PUBLIC_KEYS", auth.NewVerifier)
	signer := config.Parse(a.Env, "SERVICE_PRIVATE_KEY", func(seed string) (*auth.Signer, error) { return auth.NewSigner("order", seed) })
	inventoryURL := a.Env.RequiredInProduction("INVENTORY_URL", "http://127.0.0.1:8082")
	stepTimeout := a.Env.PositiveDuration("SAGA_STEP_TIMEOUT", 5*time.Minute)
	if err := a.Env.Err(); err != nil {
		return err
	}

	base, err := service.Connect(ctx, a, service.Dependencies{MongoURI: mongoURI, Brokers: brokers, Topic: events.OrderTopic, Service: "order"})
	if err != nil {
		return err
	}
	redis := cache.NewClient(redisAddr, redisPassword)
	a.OnClose(func() { _ = redis.Close() })
	a.Check("redis", false, func(ctx context.Context) error { return redis.Ping(ctx).Err() })

	repo, err := store.New(ctx, base.DB, base.Outbox, redis, a.Log)
	if err != nil {
		return err
	}
	orders := app.New(repo, catalog.New(inventoryURL, signer), stepTimeout, a.Log)
	handlers := map[string]messaging.Handler{}
	for _, answer := range []string{events.InventoryReserved, events.InventoryReservationFailed, events.InventoryConfirmed, events.InventoryConfirmationFailed,
		events.InventoryReleased, events.PaymentSucceeded, events.PaymentFailed, events.PaymentRefunded} {
		handlers[answer] = orders.HandleAnswer
	}
	if err := base.Consume(ctx, a, handlers, events.InventoryTopic, events.PaymentTopic); err != nil {
		return err
	}
	a.Go(func(ctx context.Context) error {
		return worker.Loop(ctx, a.Log, "saga recovery", time.Second, nil, orders.Recover)
	})
	api.Register(a.Mux, verifier, orders)
	return nil
}
