package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestStandardFields(t *testing.T) {
	var buf bytes.Buffer
	ctx := WithRequestID(context.Background(), "req-1")
	ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}}))

	New(&buf, "order", slog.LevelInfo).With("k", "v").ErrorContext(ctx, "boom", "error", errors.New("cause"))

	var got map[string]any
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["time"] == nil {
		t.Error("missing time")
	}
	want := map[string]string{
		"level": "ERROR", "msg": "boom", "service": "order", "k": "v", "error": "cause",
		"request_id": "req-1", "trace_id": "01000000000000000000000000000000",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %s", k, got[k], v)
		}
	}
}

func TestContextIDsOmittedWhenAbsent(t *testing.T) {
	var buf bytes.Buffer
	New(&buf, "order", slog.LevelInfo).Info("hi")
	if s := buf.String(); strings.Contains(s, "request_id") || strings.Contains(s, "trace_id") {
		t.Errorf("unexpected IDs in %s", s)
	}
}

func TestLevelFilters(t *testing.T) {
	var buf bytes.Buffer
	New(&buf, "order", slog.LevelWarn).Info("hidden")
	if buf.Len() != 0 {
		t.Errorf("info was logged at warn level: %s", buf.String())
	}
}

func TestRedaction(t *testing.T) {
	var buf bytes.Buffer
	New(&buf, "order", slog.LevelInfo).With("Access-Token", "leak").Info("x",
		"password", "leak", "customer_email", "leak",
		slog.Group("card", "card_number", "leak"), slog.Group("secrets", "inner", "leak"),
		"order_id", "kept")
	if s := buf.String(); strings.Contains(s, "leak") || !strings.Contains(s, "kept") {
		t.Errorf("bad redaction: %s", s)
	}
}
