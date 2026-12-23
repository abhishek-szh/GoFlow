// Command gateway runs the GoFlow API gateway, the only public entry point.
package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"golang.org/x/crypto/bcrypt"

	"goflow/pkg/auth"
	"goflow/pkg/cache"
	"goflow/pkg/config"
	"goflow/pkg/mongodb"
	"goflow/pkg/service"
	"goflow/services/gateway/internal/identity"
	"goflow/services/gateway/internal/proxy"
	"goflow/services/gateway/internal/ratelimit"
)

func main() { service.Main("gateway", 8080, 9180, setup) }

func setup(ctx context.Context, a *service.App) error {
	mongoURI := a.Env.Required("MONGO_URI")
	redisAddr, redisPassword := a.Env.String("REDIS_ADDR", "localhost:6379"), a.Env.Required("REDIS_PASSWORD")
	signer := config.Parse(a.Env, "AUTH_PRIVATE_KEY", func(seed string) (*auth.Signer, error) { return auth.NewSigner("gateway", seed) })
	accessTTL := a.Env.PositiveDuration("ACCESS_TOKEN_TTL", 15*time.Minute)
	adminEmail, adminPassword := a.Env.String("ADMIN_EMAIL", ""), a.Env.String("ADMIN_PASSWORD", "")
	upstreamTimeout := a.Env.PositiveDuration("UPSTREAM_TIMEOUT", 10*time.Second)
	origins := a.Env.List("CORS_ALLOWED_ORIGINS", "")
	proxies, err := ratelimit.ParseProxies(a.Env.List("TRUSTED_PROXIES", ""))
	if err != nil {
		a.Env.Fail("TRUSTED_PROXIES", "%s", err)
	}
	limits := proxy.Limits{
		Auth:  a.Env.PositiveInt("RATE_LIMIT_AUTH_PER_MINUTE", 20),
		Read:  a.Env.PositiveInt("RATE_LIMIT_READ_PER_MINUTE", 600),
		Write: a.Env.PositiveInt("RATE_LIMIT_WRITE_PER_MINUTE", 120),
	}
	upstream := func(key string, port int) http.Handler {
		raw := a.Env.RequiredInProduction(key, fmt.Sprintf("http://127.0.0.1:%d", port))
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			a.Env.Fail(key, "must be a URL such as http://order:8080")
			return nil
		}
		return proxy.New(u, upstreamTimeout, a.Log)
	}
	up := proxy.Upstreams{Orders: upstream("ORDER_URL", 8081), Inventory: upstream("INVENTORY_URL", 8082),
		Payments: upstream("PAYMENT_URL", 8083), Notifications: upstream("NOTIFICATION_URL", 8084)}
	if err := a.Env.Err(); err != nil {
		return err
	}
	verifier, err := auth.NewVerifier("gateway=" + signer.PublicKey())
	if err != nil {
		return err
	}

	db, err := mongodb.Connect(ctx, a.Log, mongoURI)
	if err != nil {
		return err
	}
	a.OnClose(func() { _ = mongodb.Disconnect(db.Client()) })
	// Tokens are verified without the database, so only sign-in depends on it.
	a.Check("mongodb", false, func(ctx context.Context) error { return db.Client().Ping(ctx, nil) })
	redis := cache.NewClient(redisAddr, redisPassword)
	a.OnClose(func() { _ = redis.Close() })
	a.Check("redis", false, func(ctx context.Context) error { return redis.Ping(ctx).Err() })

	accounts, err := identity.New(ctx, db, signer, accessTTL, bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	if adminEmail != "" {
		if err := accounts.EnsureAdmin(ctx, a.Log, adminEmail, adminPassword); err != nil {
			return fmt.Errorf("administrator: %w", err)
		}
	}

	limiter := ratelimit.New(redis, verifier, proxies, a.Log)
	for pattern, h := range accounts.Handlers() {
		a.Mux.Handle(pattern, limiter.Limit(ratelimit.Policy{Category: "auth", PerMinute: limits.Auth, FailClosed: true, ByIP: true}, h))
	}
	proxy.Routes(a.Mux, verifier, limiter, limits, up)
	a.Wrap = func(next http.Handler) http.Handler { return proxy.CORS(origins, next) }
	return nil
}
