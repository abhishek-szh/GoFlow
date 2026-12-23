// Command inventory runs the GoFlow inventory service.
package main

import (
	"context"
	"time"

	"goflow/contracts/events"
	"goflow/pkg/auth"
	"goflow/pkg/cache"
	"goflow/pkg/config"
	"goflow/pkg/service"
	"goflow/pkg/worker"
	"goflow/services/inventory/internal/api"
	"goflow/services/inventory/internal/store"
)

func main() { service.Main("inventory", 8082, 9182, setup) }

func setup(ctx context.Context, a *service.App) error {
	mongoURI := a.Env.Required("MONGO_URI")
	brokers := a.Env.List("KAFKA_BROKERS", "localhost:29092")
	redisAddr, redisPassword := a.Env.String("REDIS_ADDR", "localhost:6379"), a.Env.Required("REDIS_PASSWORD")
	verifier := config.Parse(a.Env, "AUTH_PUBLIC_KEYS", auth.NewVerifier)
	reservationTTL := a.Env.PositiveDuration("RESERVATION_TTL", 15*time.Minute)
	if err := a.Env.Err(); err != nil {
		return err
	}

	base, err := service.Connect(ctx, a, service.Dependencies{MongoURI: mongoURI, Brokers: brokers, Topic: events.InventoryTopic, Service: "inventory"})
	if err != nil {
		return err
	}
	redis := cache.NewClient(redisAddr, redisPassword)
	a.OnClose(func() { _ = redis.Close() })
	a.Check("redis", false, func(ctx context.Context) error { return redis.Ping(ctx).Err() })

	s, err := store.New(ctx, base.DB, base.Outbox, redis, reservationTTL, a.Log)
	if err != nil {
		return err
	}
	if err := base.Consume(ctx, a, api.Handlers(s), events.OrderTopic); err != nil {
		return err
	}
	a.Go(func(ctx context.Context) error {
		return worker.Loop(ctx, a.Log, "reservation expiry", time.Second, nil, s.ExpireDue)
	})
	api.Register(a.Mux, verifier, s)
	return nil
}
