// Package trafficgen generates load from inside the gateway process: each
// worker issues real streaming chat completions through the gateway's own
// HTTP loopback endpoint, so flood traffic traverses the exact production
// chain — sandbox gate, auth, metrics, admission control, metering, proxy —
// instead of being simulated. It authenticates with the process-private
// internal token and the configured tenant API keys.
package trafficgen

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Config sets up the generator.
type Config struct {
	// BaseURL is the gateway's loopback origin, e.g. http://127.0.0.1:8080.
	BaseURL string
	// InternalToken authenticates against the sandbox gate.
	InternalToken string
	// Model is the model name placed in generated request bodies.
	Model string
	// Prompt is the user content of generated requests.
	Prompt string
	// MaxTokens bounds each generated completion.
	MaxTokens int
	// MaxConcurrency caps workers per Start call.
	MaxConcurrency int
	// Log receives lifecycle events; nil uses slog.Default().
	Log *slog.Logger
}

// defaults for unset Config fields.
const (
	defaultPrompt         = "Explain load shedding in one paragraph."
	defaultMaxTokens      = 96
	defaultMaxConcurrency = 16
	// workerPause is the gap between two requests of one worker, so a flood
	// holds slots rather than firing disconnected one-shots.
	workerPause = 150 * time.Millisecond
	// retryWaitCap bounds how long a worker honours Retry-After.
	retryWaitCap = 2 * time.Second
)

// Generator drives per-tenant load. All methods are safe for concurrent use.
type Generator struct {
	cfg    Config
	log    *slog.Logger
	client *http.Client

	mu    sync.Mutex
	pools map[string]*pool
}

// pool is one tenant's running workers and one-shot bursts, sharing a
// context so Stop cancels everything the tenant has in flight.
type pool struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   sync.WaitGroup
	active atomic.Int64
}

// newPool returns a running pool bound to a fresh context.
func newPool() *pool {
	ctx, cancel := context.WithCancel(context.Background())
	return &pool{ctx: ctx, cancel: cancel}
}

// New returns a Generator targeting the gateway at cfg.BaseURL.
func New(cfg Config) *Generator {
	if cfg.Prompt == "" {
		cfg.Prompt = defaultPrompt
	}
	if cfg.MaxTokens < 1 {
		cfg.MaxTokens = defaultMaxTokens
	}
	if cfg.MaxConcurrency < 1 {
		cfg.MaxConcurrency = defaultMaxConcurrency
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &Generator{
		cfg:    cfg,
		log:    cfg.Log,
		client: &http.Client{}, // no timeout: streams are long-lived
		pools:  make(map[string]*pool),
	}
}

// Start replaces any running pool for the tenant with concurrency workers.
// Each worker streams one completion at a time until Stop.
func (g *Generator) Start(tenant, apiKey string, concurrency int) error {
	if apiKey == "" {
		return fmt.Errorf("tenant %q has no API key configured", tenant)
	}
	if concurrency < 1 {
		concurrency = 1
	}
	if concurrency > g.cfg.MaxConcurrency {
		concurrency = g.cfg.MaxConcurrency
	}

	g.Stop(tenant)

	p := newPool()
	p.active.Add(int64(concurrency))

	g.mu.Lock()
	g.pools[tenant] = p
	g.mu.Unlock()

	for i := 0; i < concurrency; i++ {
		p.done.Add(1)
		go func() {
			defer p.done.Done()
			defer p.active.Add(-1)
			g.worker(p.ctx, tenant, apiKey)
		}()
	}
	g.log.Info("traffic generator started", "tenant", tenant, "concurrency", concurrency)
	return nil
}

// Burst fires count one-shot requests for the tenant on top of any running
// pool, e.g. "send 3 as tenant-b".
func (g *Generator) Burst(tenant, apiKey string, count int) {
	if apiKey == "" || count < 1 {
		return
	}
	if count > g.cfg.MaxConcurrency {
		count = g.cfg.MaxConcurrency
	}

	g.mu.Lock()
	p, ok := g.pools[tenant]
	if !ok {
		p = newPool()
		g.pools[tenant] = p
	}
	g.mu.Unlock()

	for i := 0; i < count; i++ {
		p.done.Add(1)
		p.active.Add(1)
		go func() {
			defer p.done.Done()
			defer p.active.Add(-1)
			g.sendOnce(p.ctx, tenant, apiKey)
		}()
	}
	g.log.Info("traffic burst fired", "tenant", tenant, "count", count)
}

// Stop cancels the tenant's workers and waits for them to finish.
func (g *Generator) Stop(tenant string) {
	g.mu.Lock()
	p, ok := g.pools[tenant]
	delete(g.pools, tenant)
	g.mu.Unlock()
	if !ok {
		return
	}
	p.cancel()
	p.done.Wait()
}

// StopAll stops every tenant's workers; used by the "Stop traffic" button.
func (g *Generator) StopAll() {
	g.mu.Lock()
	stopped := make([]*pool, 0, len(g.pools))
	for tenant, p := range g.pools {
		stopped = append(stopped, p)
		delete(g.pools, tenant)
	}
	g.mu.Unlock()
	for _, p := range stopped {
		p.cancel()
	}
	for _, p := range stopped {
		p.done.Wait()
	}
}

// Status reports the live worker count per tenant.
func (g *Generator) Status() map[string]int {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make(map[string]int, len(g.pools))
	for tenant, p := range g.pools {
		if n := p.active.Load(); n > 0 {
			out[tenant] = int(n)
		}
	}
	return out
}

// Close stops everything; call on process shutdown.
func (g *Generator) Close() {
	g.StopAll()
}

// worker issues back-to-back streaming completions until the context ends.
func (g *Generator) worker(ctx context.Context, tenant, apiKey string) {
	for {
		wait := g.sendOnce(ctx, tenant, apiKey)
		if wait < 0 {
			return
		}
		if wait == 0 {
			wait = workerPause
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// sendOnce performs one streaming completion. It returns the delay the
// worker should wait before the next request: negative when the context is
// done, 0 on success, or the honoured Retry-After on a 429.
func (g *Generator) sendOnce(ctx context.Context, tenant, apiKey string) time.Duration {
	body, _ := json.Marshal(map[string]any{
		"model": g.cfg.Model,
		"messages": []map[string]string{
			{"role": "user", "content": g.cfg.Prompt},
		},
		"max_tokens":     g.cfg.MaxTokens,
		"stream":         true,
		"stream_options": map[string]any{"include_usage": true},
	})

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		g.cfg.BaseURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return -1
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("X-Internal-Token", g.cfg.InternalToken)

	resp, err := g.client.Do(req)
	if err != nil {
		// Cancelled context is the normal shutdown path.
		if ctx.Err() != nil {
			return -1
		}
		return retryWaitCap
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode == http.StatusTooManyRequests {
		wait := retryWaitCap
		if retryAfter := resp.Header.Get("Retry-After"); retryAfter != "" {
			if secs, err := strconv.Atoi(retryAfter); err == nil {
				wait = time.Duration(secs) * time.Second
			}
		}
		return wait
	}
	return 0
}

// MaxConcurrency reports the per-tenant worker ceiling the API uses to
// validate caller requests before clamping them.
func (g *Generator) MaxConcurrency() int {
	return g.cfg.MaxConcurrency
}
