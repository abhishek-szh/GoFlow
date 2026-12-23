// Package catalog reads prices from the inventory service.
package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sony/gobreaker/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"goflow/pkg/auth"
	"goflow/services/order/internal/domain"
)

// Client calls inventory with a service token. After five failures in a row
// the circuit opens and calls fail at once for five seconds.
type Client struct {
	baseURL string
	signer  *auth.Signer
	http    *http.Client
	breaker *gobreaker.CircuitBreaker[map[string]domain.Price]
}

// New returns a client for the service at baseURL.
func New(baseURL string, signer *auth.Signer) *Client {
	return &Client{
		baseURL: baseURL, signer: signer,
		http: &http.Client{Timeout: 2 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)},
		breaker: gobreaker.NewCircuitBreaker[map[string]domain.Price](gobreaker.Settings{
			Name: "inventory", Timeout: 5 * time.Second,
			ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= 5 },
		}),
	}
}

// Prices asks at most twice.
func (c *Client) Prices(ctx context.Context, ids []string) (prices map[string]domain.Price, err error) {
	for range 2 {
		prices, err = c.breaker.Execute(func() (map[string]domain.Price, error) { return c.fetch(ctx, ids) })
		if err == nil || ctx.Err() != nil {
			break
		}
	}
	return prices, err
}

func (c *Client) fetch(ctx context.Context, ids []string) (map[string]domain.Price, error) {
	token, err := c.signer.ServiceToken()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/internal/v1/prices?ids="+url.QueryEscape(strings.Join(ids, ",")), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("inventory answered %s", resp.Status)
	}
	var body struct {
		Prices []struct {
			ProductID string
			Price     int64
			Currency  string
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("decode prices: %w", err)
	}
	prices := make(map[string]domain.Price, len(body.Prices))
	for _, p := range body.Prices {
		prices[p.ProductID] = domain.Price{Amount: p.Price, Currency: p.Currency}
	}
	return prices, nil
}
