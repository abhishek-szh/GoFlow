// Package messaging moves events between a service's database and Kafka.
//
// Delivery is at least once. The outbox commits events together with the state
// change that caused them; the inbox makes processing the same event twice
// harmless. Nothing here is exactly-once end to end.
package messaging

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// Origin links work to what caused it. Documents that a background worker picks
// up later store it, so that correlation and tracing continue there.
type Origin struct {
	CorrelationID string            `bson:"correlationId"`
	CausationID   string            `bson:"causationId,omitempty"`
	Trace         map[string]string `bson:"trace,omitempty"`
}

type originKey struct{}

// WithCause sets the correlation and causation IDs of events emitted under ctx.
func WithCause(ctx context.Context, correlationID, causationID string) context.Context {
	return context.WithValue(ctx, originKey{}, Origin{CorrelationID: correlationID, CausationID: causationID})
}

// OriginOf captures the origin of ctx.
func OriginOf(ctx context.Context) Origin {
	o, _ := ctx.Value(originKey{}).(Origin)
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	o.Trace = carrier
	return o
}

// Context restores the origin on ctx.
func (o Origin) Context(ctx context.Context) context.Context {
	ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(o.Trace))
	return WithCause(ctx, o.CorrelationID, o.CausationID)
}
