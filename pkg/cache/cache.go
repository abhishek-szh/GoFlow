// Package cache is a read-through cache on Redis. It is never a source of
// truth: when Redis is down every read simply goes to the database.
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
)

var requests = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_cache_requests_total", Help: "Cache lookups by result."}, []string{"cache", "result"})

// tombstone replaces an invalidated value for a while. A reader that loaded the
// old value before the write cannot store it over the tombstone.
const (
	tombstone    = "-"
	tombstoneTTL = 5 * time.Second
)

// NewClient connects with short timeouts, so a slow Redis cannot slow requests.
func NewClient(addr, password string) *redis.Client {
	return redis.NewClient(&redis.Options{Addr: addr, Password: password,
		DialTimeout: 250 * time.Millisecond, ReadTimeout: 250 * time.Millisecond, WriteTimeout: 250 * time.Millisecond,
		PoolTimeout: 250 * time.Millisecond, MaxRetries: -1, DialerRetries: 1})
}

// Cache holds JSON-encoded values of one kind.
type Cache[T any] struct {
	redis *redis.Client
	name  string
	ttl   time.Duration
	log   *slog.Logger
}

// New returns a cache whose keys start with name.
func New[T any](client *redis.Client, log *slog.Logger, name string, ttl time.Duration) *Cache[T] {
	return &Cache[T]{redis: client, name: name, ttl: ttl, log: log}
}

func (c *Cache[T]) key(id string) string { return "goflow:" + c.name + ":" + id }

// Get returns the cached value or loads and stores it.
func (c *Cache[T]) Get(ctx context.Context, id string, load func(context.Context) (T, error)) (T, error) {
	data, err := c.redis.Get(ctx, c.key(id)).Result()
	switch {
	case err == nil && data != tombstone:
		var v T
		if err := json.Unmarshal([]byte(data), &v); err == nil {
			requests.WithLabelValues(c.name, "hit").Inc()
			return v, nil
		}
		c.Invalidate(ctx, id) // written by an incompatible version
		requests.WithLabelValues(c.name, "miss").Inc()
	case err == nil || errors.Is(err, redis.Nil):
		requests.WithLabelValues(c.name, "miss").Inc()
	default:
		requests.WithLabelValues(c.name, "error").Inc()
		c.log.WarnContext(ctx, "cache read failed", "cache", c.name, "error", err)
		return load(ctx)
	}

	v, err := load(ctx)
	if err != nil {
		return v, err
	}
	if data, err := json.Marshal(v); err == nil {
		if err := c.redis.SetNX(ctx, c.key(id), data, c.ttl).Err(); err != nil {
			c.log.WarnContext(ctx, "cache write failed", "cache", c.name, "error", err)
		}
	}
	return v, nil
}

// Invalidate drops values after their database write has committed. If Redis is
// unreachable, the stale value lives on for at most the TTL.
func (c *Cache[T]) Invalidate(ctx context.Context, ids ...string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	pipe := c.redis.Pipeline()
	for _, id := range ids {
		pipe.Set(ctx, c.key(id), tombstone, tombstoneTTL)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		c.log.WarnContext(ctx, "cache invalidation failed", "cache", c.name, "error", err)
	}
}
