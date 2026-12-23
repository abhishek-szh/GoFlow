package httpserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"
)

// start serves a handler that blocks until release is closed, sends one
// request, and returns once that request is in flight.
func start(t *testing.T, timeout time.Duration) (cancel context.CancelFunc, release chan struct{}, body, done chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	started := make(chan struct{})
	release, body, done = make(chan struct{}), make(chan error, 1), make(chan error, 1)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		Live(w, r)
	})
	go func() { done <- serve(ctx, slog.New(slog.DiscardHandler), ln, h, timeout) }()
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String())
		if err == nil {
			_, err = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}
		body <- err
	}()
	<-started
	return cancel, release, body, done
}

func TestShutdownWaitsForInFlightRequest(t *testing.T) {
	cancel, release, body, done := start(t, 5*time.Second)
	cancel()
	select {
	case err := <-done:
		t.Fatalf("returned before the request finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-body; err != nil {
		t.Errorf("in-flight request failed: %v", err)
	}
	if err := <-done; err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func TestShutdownIsBounded(t *testing.T) {
	cancel, release, _, done := start(t, 20*time.Millisecond)
	defer close(release)
	cancel()
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, want deadline exceeded", err)
	}
}

func TestRunReportsAddressInUse(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	if err := Run(context.Background(), slog.New(slog.DiscardHandler), ln.Addr().String(), http.NotFoundHandler(), time.Second); err == nil {
		t.Error("expected a listen error")
	}
}
