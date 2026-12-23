// Package service runs a GoFlow process: configuration, logging, tracing,
// health endpoints, background tasks and graceful shutdown.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"golang.org/x/sync/errgroup"

	"goflow/pkg/config"
	"goflow/pkg/httpserver"
	"goflow/pkg/httpx"
	"goflow/pkg/logger"
	"goflow/pkg/observability"
)

// App collects what a service consists of.
type App struct {
	Env *config.Loader
	Log *slog.Logger
	Mux *http.ServeMux
	// Wrap, when set, surrounds Mux with more middleware.
	Wrap func(http.Handler) http.Handler

	checks  []check
	tasks   []func(context.Context) error
	closers []func()
}

type check struct {
	name     string
	required bool
	ping     func(context.Context) error
}

// Go adds a background task. It must return nil soon after ctx ends; an error
// stops the process so that it can be restarted.
func (a *App) Go(task func(context.Context) error) { a.tasks = append(a.tasks, task) }

// OnClose registers cleanup that runs, last first, once all tasks have ended.
func (a *App) OnClose(f func()) { a.closers = append(a.closers, f) }

// Check adds a dependency to /health/ready. The service is unready without a
// required one, and only degraded without any other.
func (a *App) Check(name string, required bool, ping func(context.Context) error) {
	a.checks = append(a.checks, check{name, required, ping})
}

// Main runs a service and exits. The ports are used in development only.
func Main(name string, port, metricsPort int, setup func(context.Context, *App) error) {
	err := error(nil)
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		err = healthcheck()
	} else {
		err = run(name, port, metricsPort, setup)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
		os.Exit(1)
	}
}

func run(name string, port, metricsPort int, setup func(context.Context, *App) error) error {
	env := config.NewLoader(os.LookupEnv)
	cfg := env.Base(fmt.Sprintf("127.0.0.1:%d", port))
	metricsAddr := env.RequiredInProduction("METRICS_ADDR", fmt.Sprintf("127.0.0.1:%d", metricsPort))
	log := logger.New(os.Stdout, name, cfg.LogLevel)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	stopTracing, err := observability.SetupTracing(ctx, name)
	if err != nil {
		return err
	}
	app := &App{Env: env, Log: log, Mux: http.NewServeMux()}
	app.OnClose(func() {
		flush, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := stopTracing(flush); err != nil {
			log.Warn("some spans were not exported", "error", err)
		}
	})
	defer func() {
		for i := len(app.closers) - 1; i >= 0; i-- {
			app.closers[i]()
		}
		log.Info("stopped")
	}()
	log.Info("starting", "env", cfg.Env)
	if err := setup(ctx, app); err != nil {
		return err
	}
	if err := env.Err(); err != nil {
		return err
	}

	app.Mux.HandleFunc("GET /health/live", httpserver.Live)
	app.Mux.Handle("GET /health/ready", httpx.Handler(app.ready))
	routes := http.Handler(http.HandlerFunc(app.route))
	if app.Wrap != nil {
		routes = app.Wrap(routes)
	}
	handler := otelhttp.NewHandler(httpx.Middleware(log, routes), name,
		otelhttp.WithFilter(func(r *http.Request) bool { return !strings.HasPrefix(r.URL.Path, "/health/") }))
	metrics := http.NewServeMux()
	metrics.Handle("GET /metrics", promhttp.Handler())

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return httpserver.Run(ctx, log, cfg.HTTPAddr, handler, cfg.ShutdownTimeout) })
	g.Go(func() error { return httpserver.Run(ctx, log, metricsAddr, metrics, cfg.ShutdownTimeout) })
	for _, task := range app.tasks {
		g.Go(func() error { return task(ctx) })
	}
	return g.Wait()
}

// route turns the mux's plain-text 404 and 405 into the common error format.
func (a *App) route(w http.ResponseWriter, r *http.Request) {
	h, pattern := a.Mux.Handler(r)
	if pattern != "" {
		a.Mux.ServeHTTP(w, r)
		return
	}
	plain := &statusOnly{header: w.Header()}
	h.ServeHTTP(plain, r)
	err := httpx.NotFound("route")
	if plain.status == http.StatusMethodNotAllowed {
		err = httpx.NewError(plain.status, "METHOD_NOT_ALLOWED", r.Method+" is not supported here")
	}
	httpx.WriteError(w, r, err)
}

type statusOnly struct {
	header http.Header
	status int
}

func (s *statusOnly) Header() http.Header         { return s.header }
func (s *statusOnly) Write(b []byte) (int, error) { return len(b), nil }
func (s *statusOnly) WriteHeader(status int)      { s.status = status }

func (a *App) ready(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	results := make([]error, len(a.checks))
	var g errgroup.Group
	for i, c := range a.checks {
		g.Go(func() error { results[i] = c.ping(ctx); return nil })
	}
	_ = g.Wait()

	code, status := http.StatusOK, "ok"
	dependencies := map[string]string{}
	for i, c := range a.checks {
		dependencies[c.name] = "up"
		if results[i] == nil {
			continue
		}
		dependencies[c.name] = "down"
		a.Log.WarnContext(ctx, "dependency check failed", "dependency", c.name, "error", results[i])
		if c.required {
			code, status = http.StatusServiceUnavailable, "unavailable"
		} else if code == http.StatusOK {
			status = "degraded"
		}
	}
	return httpx.WriteJSON(w, code, map[string]any{"status": status, "dependencies": dependencies})
}

// healthcheck lets a container probe itself without extra tools in the image.
func healthcheck() error {
	_, port, err := net.SplitHostPort(os.Getenv("HTTP_ADDR"))
	if err != nil {
		return errors.New("HTTP_ADDR is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port+"/health/live", nil) //nolint:gosec // only the port varies, and it is our own
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req) //nolint:gosec // see above
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return errors.New(resp.Status)
	}
	return nil
}
