// Package proxy forwards requests to the services behind the gateway.
package proxy

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"goflow/pkg/httpx"
)

// New forwards to target and turns transport failures into the common error format.
func New(target *url.URL, timeout time.Duration, log *slog.Logger) http.Handler {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = (&net.Dialer{Timeout: 2 * time.Second}).DialContext
	transport.MaxIdleConnsPerHost = 100
	p := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.SetXForwarded() // replaces whatever the client claimed
		},
		Transport: otelhttp.NewTransport(transport),
		ModifyResponse: func(r *http.Response) error {
			// The gateway sets these itself; twice would be ambiguous.
			for _, h := range []string{httpx.RequestIDHeader, "X-Content-Type-Options", "X-Frame-Options", "Content-Security-Policy", "Referrer-Policy", "Cache-Control"} {
				r.Header.Del(h)
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			var tooLarge *http.MaxBytesError
			var netErr net.Error
			switch {
			case errors.As(err, &tooLarge):
				err = httpx.NewError(http.StatusRequestEntityTooLarge, "TOO_LARGE", "the request body is too large")
			case errors.Is(err, context.Canceled): // WriteError knows this one
			case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
				log.ErrorContext(r.Context(), "upstream timed out", "upstream", target.Host, "error", err)
				err = httpx.NewError(http.StatusGatewayTimeout, "UPSTREAM_TIMEOUT", "the service did not answer in time")
			default:
				log.ErrorContext(r.Context(), "upstream failed", "upstream", target.Host, "error", err)
				err = httpx.NewError(http.StatusBadGateway, "UPSTREAM_UNAVAILABLE", "the service is unavailable; try again")
			}
			httpx.WriteError(w, r, err)
		},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		p.ServeHTTP(w, r.WithContext(ctx))
	})
}

// CORS lets browsers on the listed origins use the API. With none listed, no
// cross-origin access is possible.
func CORS(origins []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		origin := r.Header.Get("Origin")
		allowed := origin != "" && slices.Contains(origins, origin)
		if allowed {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Expose-Headers", strings.Join([]string{httpx.RequestIDHeader, "Location", "Retry-After", "Idempotency-Replayed"}, ", "))
		}
		if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
			if allowed {
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT")
				w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, "+httpx.RequestIDHeader)
				w.Header().Set("Access-Control-Max-Age", "600")
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
