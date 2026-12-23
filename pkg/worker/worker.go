// Package worker runs background loops that survive errors.
package worker

import (
	"context"
	"log/slog"
	"time"
)

const maxBackoff = 10 * time.Second

// Loop calls fn until ctx ends: at once while fn reports more work, otherwise
// after interval or when wake fires. Errors are logged and retried with
// exponential backoff, so an outage never stops the loop.
func Loop(ctx context.Context, log *slog.Logger, name string, interval time.Duration, wake <-chan struct{}, fn func(context.Context) (more bool, err error)) error {
	failures := 0
	for ctx.Err() == nil {
		more, err := fn(ctx)
		if ctx.Err() != nil {
			break
		}
		delay := interval
		if err != nil {
			delay = Backoff(failures, max(interval, 100*time.Millisecond), maxBackoff)
			failures++
			log.ErrorContext(ctx, "background task failed", "task", name, "retry_in", delay.String(), "error", err)
			Sleep(ctx, delay) // a wake-up must not bypass the backoff
			continue
		}
		failures = 0
		if more {
			continue
		}
		select {
		case <-ctx.Done():
		case <-wake:
		case <-time.After(delay):
		}
	}
	return nil
}

// Backoff returns base doubled attempt times, at most limit.
func Backoff(attempt int, base, limit time.Duration) time.Duration {
	for ; attempt > 0 && base < limit; attempt-- {
		base *= 2
	}
	return min(base, limit)
}

// Sleep waits for d or until ctx ends.
func Sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// Wake signals a channel of capacity 1 without blocking.
func Wake(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
