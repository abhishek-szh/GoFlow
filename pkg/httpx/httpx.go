// Package httpx holds the HTTP conventions shared by all services: JSON
// bodies, one error format and the middleware every request passes through.
package httpx

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/trace"

	"goflow/pkg/logger"
)

// StatusClientClosed marks requests whose client left early. Nobody receives it;
// it keeps them out of the error rate.
const StatusClientClosed = 499

const (
	maxBody        = 1 << 20
	requestTimeout = 15 * time.Second
	// RequestIDHeader carries the request ID in both directions.
	RequestIDHeader = "X-Request-ID"
)

var (
	requestCount = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_http_requests_total", Help: "HTTP requests."}, []string{"route", "status"})
	latency      = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "goflow_http_request_duration_seconds", Help: "HTTP request duration.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}}, []string{"route"})
	validRequestID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
)

// Error is an error the client may see.
type Error struct {
	Status  int
	Code    string
	Message string
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// NewError builds an Error.
func NewError(status int, code, message string) *Error {
	return &Error{Status: status, Code: code, Message: message}
}

// Invalid is a 400 with a reason.
func Invalid(message string) *Error {
	return NewError(http.StatusBadRequest, "INVALID_REQUEST", message)
}

// NotFound is a 404. It is also the answer for data the caller may not see.
func NotFound(what string) *Error {
	return NewError(http.StatusNotFound, "NOT_FOUND", what+" not found")
}

// Handler is an http.HandlerFunc that may return an error.
type Handler func(w http.ResponseWriter, r *http.Request) error

func (h Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := h(w, r); err != nil {
		WriteError(w, r, err)
	}
}

// WriteJSON sends v.
func WriteJSON(w http.ResponseWriter, status int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the client is gone; nothing to do
	return nil
}

// WriteError sends err in the common format. Anything but *Error is logged and
// reported without details.
func WriteError(w http.ResponseWriter, r *http.Request, err error) {
	var e *Error
	if errors.Is(err, context.Canceled) { // the client left, which is no fault of ours
		err = NewError(StatusClientClosed, "CLIENT_CLOSED", "the client went away")
	}
	if !errors.As(err, &e) {
		slog.ErrorContext(r.Context(), "request failed", "error", err)
		e = NewError(http.StatusInternalServerError, "INTERNAL", "internal error")
		if errors.Is(err, context.DeadlineExceeded) {
			e = NewError(http.StatusServiceUnavailable, "TIMEOUT", "the request took too long; try again")
		}
	}
	_ = WriteJSON(w, e.Status, map[string]any{"error": map[string]string{
		"code": e.Code, "message": e.Message, "requestId": w.Header().Get(RequestIDHeader)}})
}

// Decode reads exactly one JSON value with no unknown fields.
func Decode[T any](r *http.Request) (T, error) {
	var v T
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(&v)
	if err == nil && dec.Decode(&struct{}{}) != io.EOF {
		err = errors.New("unexpected data after the JSON body")
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return v, NewError(http.StatusRequestEntityTooLarge, "TOO_LARGE", "the request body is too large")
	}
	if err != nil {
		return v, Invalid("invalid JSON body: " + err.Error())
	}
	return v, nil
}

// Page is one page of a list. NextCursor is empty on the last page.
type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"nextCursor,omitempty"`
}

// NewPage expects up to limit+1 items; the extra one shows there is a next page.
func NewPage[T any](items []T, limit int, cursor func(T) string) Page[T] {
	p := Page[T]{Items: items}
	if items == nil {
		p.Items = []T{}
	}
	if len(items) > limit {
		p.Items = items[:limit]
		p.NextCursor = cursor(items[limit-1])
	}
	return p
}

// PageParams reads ?limit= (1 to 100, default 20) and ?cursor=.
func PageParams(r *http.Request) (limit int, cursor string, err error) {
	limit, cursor = 20, r.URL.Query().Get("cursor")
	if s := r.URL.Query().Get("limit"); s != "" {
		if limit, err = strconv.Atoi(s); err != nil || limit < 1 || limit > 100 {
			return 0, "", Invalid("limit must be between 1 and 100")
		}
	}
	if len(cursor) > 100 {
		return 0, "", Invalid("invalid cursor")
	}
	return limit, cursor, nil
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// Middleware adds a request ID, limits, security headers, metrics, an access
// log entry and panic recovery.
func Middleware(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := r.Header.Get(RequestIDHeader)
		if !validRequestID.MatchString(id) {
			id = uuid.NewString()
		}
		r.Header.Set(RequestIDHeader, id) // forwarded by the gateway
		h := w.Header()
		h.Set(RequestIDHeader, id)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")

		ctx, cancel := context.WithTimeout(logger.WithRequestID(r.Context(), id), requestTimeout)
		defer cancel()
		r = r.WithContext(ctx)
		rec := &recorder{ResponseWriter: w}
		r.Body = http.MaxBytesReader(rec, r.Body, maxBody)

		defer func() {
			if p := recover(); p != nil {
				log.ErrorContext(ctx, "panic", "panic", p, "stack", string(debug.Stack()))
				if rec.status == 0 {
					WriteError(rec, r, NewError(http.StatusInternalServerError, "INTERNAL", "internal error"))
				}
			}
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}
			trace.SpanFromContext(ctx).SetName(route)
			requestCount.WithLabelValues(route, strconv.Itoa(rec.status)).Inc()
			latency.WithLabelValues(route).Observe(time.Since(start).Seconds())
			level := slog.LevelInfo
			if rec.status >= 500 {
				level = slog.LevelError
			}
			log.Log(ctx, level, "http request", "method", r.Method, "path", r.URL.Path, "route", route,
				"status", rec.status, "duration_ms", time.Since(start).Milliseconds())
		}()
		next.ServeHTTP(rec, r)
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
	})
}
