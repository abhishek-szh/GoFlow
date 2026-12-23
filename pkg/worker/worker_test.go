package worker

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

func TestBackoff(t *testing.T) {
	for attempt, want := range []time.Duration{1, 2, 4, 5, 5} {
		if got := Backoff(attempt, 1, 5); got != want {
			t.Errorf("attempt %d: %d, want %d", attempt, got, want)
		}
	}
	if got := Backoff(1_000_000, time.Second, time.Minute); got != time.Minute {
		t.Errorf("large attempt: %v", got)
	}
}

func TestLoopSurvivesErrorsAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		wake := make(chan struct{}, 1)
		var at []time.Duration
		start := time.Now()
		_ = Loop(ctx, slog.New(slog.DiscardHandler), "t", time.Second, wake, func(context.Context) (bool, error) {
			at = append(at, time.Since(start))
			switch len(at) {
			case 1, 2:
				return false, errors.New("down")
			case 3:
				return true, nil
			case 4:
				Wake(wake)
			case 5:
				cancel()
			}
			return false, nil
		})
		want := []time.Duration{0, time.Second, 3 * time.Second, 3 * time.Second, 3 * time.Second}
		for i := range want {
			if at[i] != want[i] {
				t.Fatalf("ran at %v, want %v", at, want)
			}
		}
	})
}
