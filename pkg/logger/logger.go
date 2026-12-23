// Package logger defines the JSON log format shared by all services.
package logger

import (
	"context"
	"io"
	"log/slog"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

const redacted = "[REDACTED]"

// Matched as substrings of the attribute key, lower-cased without "_" and "-".
var sensitiveKeys = []string{"password", "secret", "token", "authorization", "apikey", "cookie", "cardnumber", "cvv", "email", "phone"}

type requestIDKey struct{}

// WithRequestID makes every log call that receives ctx include request_id.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

// New returns a JSON logger that tags records with the service name, and with
// the request and trace IDs found in the context passed to the log call.
//
// Redaction goes by attribute key: it cannot see inside structs passed as
// values or inside message and error text, so never put secrets there.
func New(w io.Writer, service string, level slog.Level) *slog.Logger {
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level, ReplaceAttr: redact})
	return slog.New(contextHandler{h}).With("service", service)
}

func redact(groups []string, a slog.Attr) slog.Attr {
	for _, key := range append([]string{a.Key}, groups...) {
		key = strings.NewReplacer("_", "", "-", "").Replace(strings.ToLower(key))
		for _, s := range sensitiveKeys {
			if strings.Contains(key, s) {
				return slog.String(a.Key, redacted)
			}
		}
	}
	return a
}

type contextHandler struct{ slog.Handler }

func (h contextHandler) Handle(ctx context.Context, r slog.Record) error {
	if id, ok := ctx.Value(requestIDKey{}).(string); ok {
		r.AddAttrs(slog.String("request_id", id))
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return contextHandler{h.Handler.WithAttrs(attrs)}
}

func (h contextHandler) WithGroup(name string) slog.Handler {
	return contextHandler{h.Handler.WithGroup(name)}
}
