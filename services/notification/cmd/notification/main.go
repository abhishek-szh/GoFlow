// Command notification runs the GoFlow notification service.
package main

import (
	"context"
	"time"

	"goflow/contracts/events"
	"goflow/pkg/auth"
	"goflow/pkg/config"
	"goflow/pkg/service"
	"goflow/services/notification/internal/api"
	"goflow/services/notification/internal/domain"
	"goflow/services/notification/internal/provider"
	"goflow/services/notification/internal/store"
)

func main() { service.Main("notification", 8084, 9184, setup) }

func setup(ctx context.Context, a *service.App) error {
	mongoURI := a.Env.Required("MONGO_URI")
	brokers := a.Env.List("KAFKA_BROKERS", "localhost:29092")
	verifier := config.Parse(a.Env, "AUTH_PUBLIC_KEYS", auth.NewVerifier)
	if err := a.Env.Err(); err != nil {
		return err
	}

	base, err := service.Connect(ctx, a, service.Dependencies{MongoURI: mongoURI, Brokers: brokers, Topic: events.NotificationTopic, Service: "notification"})
	if err != nil {
		return err
	}
	s, err := store.New(ctx, base.DB, base.Outbox, map[domain.Channel]provider.Provider{
		domain.Email: provider.NewLocalEmail(base.DB), domain.InApp: provider.InApp{}}, time.Second, a.Log)
	if err != nil {
		return err
	}
	if err := base.Consume(ctx, a, s.Handlers(), events.OrderTopic, events.PaymentTopic); err != nil {
		return err
	}
	a.Go(s.Run)
	api.Register(a.Mux, verifier, s)
	return nil
}
