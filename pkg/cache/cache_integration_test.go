//go:build integration

package cache

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"goflow/pkg/testkit"
)

type value struct{ N int }

func newCache(t *testing.T, addr string) *Cache[value] {
	client := NewClient(addr, testkit.Env(t, "REDIS_PASSWORD"))
	t.Cleanup(func() { _ = client.Close() })
	return New[value](client, testkit.Log(), "test-"+uuid.NewString(), time.Minute)
}

func counter(n *int, v int) func(context.Context) (value, error) {
	return func(context.Context) (value, error) { *n++; return value{v}, nil }
}

func TestHitMissAndInvalidation(t *testing.T) {
	ctx, c, loads := testkit.Context(t), newCache(t, "localhost:6379"), 0
	for range 3 {
		if v, err := c.Get(ctx, "a", counter(&loads, 1)); err != nil || v.N != 1 {
			t.Fatal(v, err)
		}
	}
	if loads != 1 {
		t.Errorf("%d loads, want 1", loads)
	}
	c.Invalidate(ctx, "a")
	if v, err := c.Get(ctx, "a", counter(&loads, 2)); err != nil || v.N != 2 {
		t.Errorf("stale value after invalidation: %v, %v", v, err)
	}
}

func TestErrorsAreNotCached(t *testing.T) {
	ctx, c, loads := testkit.Context(t), newCache(t, "localhost:6379"), 0
	boom := errors.New("boom")
	if _, err := c.Get(ctx, "a", func(context.Context) (value, error) { return value{}, boom }); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if v, err := c.Get(ctx, "a", counter(&loads, 1)); err != nil || v.N != 1 {
		t.Error(v, err)
	}
}

// A reader loads the old value, a writer commits and invalidates, and only then
// does the reader store what it read.
func TestSlowReaderCannotStoreStaleValue(t *testing.T) {
	ctx, c := testkit.Context(t), newCache(t, "localhost:6379")
	_, err := c.Get(ctx, "a", func(ctx context.Context) (value, error) {
		c.Invalidate(ctx, "a")
		return value{1}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	loads := 0
	if v, err := c.Get(ctx, "a", counter(&loads, 2)); err != nil || v.N != 2 {
		t.Errorf("served the stale value: %v, %v", v, err)
	}
}

func TestRedisUnavailable(t *testing.T) {
	ctx, c, loads := testkit.Context(t), newCache(t, "localhost:1"), 0
	start := time.Now()
	for want := 1; want <= 3; want++ {
		if v, err := c.Get(ctx, "a", counter(&loads, want)); err != nil || v.N != want {
			t.Fatal(v, err)
		}
		c.Invalidate(ctx, "a")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("reads took %v without Redis", d)
	}
}
