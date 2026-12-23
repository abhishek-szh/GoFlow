// Package ratelimit limits requests per client across all gateway instances.
package ratelimit

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"goflow/pkg/auth"
	"goflow/pkg/httpx"
)

var decisions = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_rate_limit_total", Help: "Rate limit decisions."}, []string{"category", "result"})

// A token bucket stored as the time at which it will be full again (GCRA). It
// uses the clock of Redis, so gateways need not agree on the time.
// Returns 0 if allowed, otherwise the wait in microseconds.
var bucket = redis.NewScript(`
local t = redis.call('TIME')
local now = t[1] * 1000000 + t[2]
local gap = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local full = math.max(tonumber(redis.call('GET', KEYS[1]) or now), now)
local wait = full + gap - burst * gap - now
if wait > 0 then return wait end
full = full + gap
redis.call('SET', KEYS[1], string.format('%.0f', full), 'PX', math.ceil((full - now) / 1000))
return 0`)

// Policy is the limit of one category of endpoints.
type Policy struct {
	Category  string
	PerMinute int // also the burst
	// FailClosed refuses requests while Redis is down, for endpoints where
	// unlimited attempts are worse than an outage.
	FailClosed bool
	// ByIP counts per address even for signed-in clients.
	ByIP bool
}

// Limiter applies policies.
type Limiter struct {
	redis    *redis.Client
	verifier *auth.Verifier
	trusted  []netip.Prefix
	log      *slog.Logger
}

// New returns a Limiter. trusted lists the load balancers in front of the
// gateway, whose X-Forwarded-For header is believed.
func New(client *redis.Client, verifier *auth.Verifier, trusted []netip.Prefix, log *slog.Logger) *Limiter {
	return &Limiter{redis: client, verifier: verifier, trusted: trusted, log: log}
}

// ParseProxies reads networks such as 10.0.0.0/8.
func ParseProxies(networks []string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, n := range networks {
		p, err := netip.ParsePrefix(n)
		if err != nil {
			return nil, fmt.Errorf("%q is not a network such as 10.0.0.0/8", n)
		}
		out = append(out, p)
	}
	return out, nil
}

// client identifies the caller: the user if the token is valid, otherwise the
// address.
func (l *Limiter) client(r *http.Request, p Policy) string {
	if _, token, ok := strings.Cut(r.Header.Get("Authorization"), " "); ok && !p.ByIP {
		if user, err := l.verifier.Verify(token); err == nil {
			return "user:" + user.ID
		}
	}
	return "ip:" + l.address(r)
}

// address walks from the connection back through X-Forwarded-For for as long as
// the hop is a trusted proxy. Each proxy appends the address it saw, so
// everything left of the first untrusted hop may be made up by the client.
func (l *Limiter) address(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(hops) - 1; i >= 0; i-- {
		addr, err := netip.ParseAddr(host)
		if err != nil || !slices.ContainsFunc(l.trusted, func(p netip.Prefix) bool { return p.Contains(addr.Unmap()) }) {
			break
		}
		next, err := netip.ParseAddr(strings.TrimSpace(hops[i]))
		if err != nil {
			break
		}
		host = next.Unmap().String()
	}
	return host
}

func (l *Limiter) wait(ctx context.Context, p Policy, client string) (time.Duration, error) {
	gap := time.Minute.Microseconds() / int64(p.PerMinute)
	us, err := bucket.Run(ctx, l.redis, []string{"goflow:rate:" + p.Category + ":" + client}, gap, p.PerMinute).Int64()
	return time.Duration(us) * time.Microsecond, err
}

// Limit applies p before next.
func (l *Limiter) Limit(p Policy, next http.Handler) http.Handler {
	return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		wait, err := l.wait(r.Context(), p, l.client(r, p))
		switch {
		case err != nil && p.FailClosed:
			decisions.WithLabelValues(p.Category, "error_refused").Inc()
			l.log.ErrorContext(r.Context(), "rate limiter unavailable; refusing", "category", p.Category, "error", err)
			w.Header().Set("Retry-After", "5")
			return httpx.NewError(http.StatusServiceUnavailable, "UNAVAILABLE", "try again shortly")
		case err != nil:
			decisions.WithLabelValues(p.Category, "error_allowed").Inc()
			l.log.WarnContext(r.Context(), "rate limiter unavailable; allowing", "category", p.Category, "error", err)
		case wait > 0:
			decisions.WithLabelValues(p.Category, "limited").Inc()
			seconds := int(math.Ceil(wait.Seconds()))
			w.Header().Set("Retry-After", strconv.Itoa(seconds))
			return httpx.NewError(http.StatusTooManyRequests, "RATE_LIMITED", fmt.Sprintf("too many requests; retry in %d s", seconds))
		default:
			decisions.WithLabelValues(p.Category, "allowed").Inc()
		}
		next.ServeHTTP(w, r)
		return nil
	})
}
