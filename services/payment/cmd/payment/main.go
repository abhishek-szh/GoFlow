// Command payment runs the GoFlow payment service. It only simulates payments.
package main

import (
	"context"
	"time"

	"goflow/contracts/events"
	"goflow/pkg/auth"
	"goflow/pkg/config"
	"goflow/pkg/service"
	"goflow/services/payment/internal/api"
	"goflow/services/payment/internal/provider"
	"goflow/services/payment/internal/store"
)

func main() { service.Main("payment", 8083, 9183, setup) }

func setup(ctx context.Context, a *service.App) error {
	mongoURI := a.Env.Required("MONGO_URI")
	brokers := a.Env.List("KAFKA_BROKERS", "localhost:29092")
	verifier := config.Parse(a.Env, "AUTH_PUBLIC_KEYS", auth.NewVerifier)
	scenario := a.Env.OneOf("PAYMENT_SCENARIO", provider.Scenarios...)
	timeout := a.Env.PositiveDuration("PAYMENT_PROVIDER_TIMEOUT", 2*time.Second)
	if err := a.Env.Err(); err != nil {
		return err
	}

	base, err := service.Connect(ctx, a, service.Dependencies{MongoURI: mongoURI, Brokers: brokers, Topic: events.PaymentTopic, Service: "payment"})
	if err != nil {
		return err
	}
	s, err := store.New(ctx, base.DB, base.Outbox, provider.NewSimulator(base.DB, scenario), timeout, a.Log)
	if err != nil {
		return err
	}
	if err := base.Consume(ctx, a, api.Handlers(s), events.OrderTopic); err != nil {
		return err
	}
	a.Go(s.Run)
	api.Register(a.Mux, verifier, s)
	return nil
}
