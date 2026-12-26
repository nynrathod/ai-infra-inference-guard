package router

import (
	"log/slog"
	"net/http"

	"github.com/nynrathod/inference-guard/internal/admission"
	"github.com/nynrathod/inference-guard/internal/auth"
	"github.com/nynrathod/inference-guard/internal/handler"
	"github.com/nynrathod/inference-guard/internal/metering"
	"github.com/nynrathod/inference-guard/internal/metrics"
	"github.com/nynrathod/inference-guard/internal/middleware"
	"github.com/nynrathod/inference-guard/internal/ratelimit"
)

// demoOptions carries the optional pieces the public demo deployment adds.
// All of them are nil in the Kubernetes deployment, which keeps the served
// behaviour of this function byte-for-byte what it was before the demo
// existed.
type demoOptions struct {
	api    http.Handler
	v1Gate func(http.Handler) http.Handler
	cors   func(http.Handler) http.Handler
}

// Option configures one optional demo add-on. Options are variadic so the
// production call sites (and their tests) are unchanged.
type Option func(*demoOptions)

// WithDemoAPI mounts the /api/* demo console handler. Only pass it when the
// demo is enabled; the handler is responsible for its own sandbox gating.
func WithDemoAPI(h http.Handler) Option {
	return func(o *demoOptions) { o.api = h }
}

// WithV1Gate wraps the OpenAI-compatible /v1/* chain with an extra guard
// (the sandbox session check) so the public demo deployment stays closed
// even though its tenant keys are public by design.
func WithV1Gate(gate func(http.Handler) http.Handler) Option {
	return func(o *demoOptions) { o.v1Gate = gate }
}

// WithCORS wraps the whole handler in cross-origin support so the browser
// console can call the gateway from another origin. It stays outermost so
// every response — including errors — carries the CORS headers.
func WithCORS(cors func(http.Handler) http.Handler) Option {
	return func(o *demoOptions) { o.cors = cors }
}

// New assembles the gateway's root handler: OpenAI-compatible routes behind
// authentication, per-tenant admission control and per-tenant token budgets,
// wrapped in cross-cutting middleware. Metering sits directly above the
// proxy (only admitted requests are metered, and it needs the tenant from
// auth), while metrics and the access logger stay above so budget
// rejections are logged and counted like any other response. The optional
// rate limiter (request-count admission control) sits between admission and
// metering: rejected requests must not reserve token budget.
func New(log *slog.Logger, authenticator *auth.Authenticator, admissionCtl *admission.Controller, rateLimiter *ratelimit.Limiter, m *metrics.Metrics, meter *metering.Metering, upstream http.Handler, opts ...Option) http.Handler {
	var inner http.Handler = meter.Middleware(upstream)
	if rateLimiter != nil {
		inner = rateLimiter.Middleware(inner)
	}
	inner = admissionCtl.Middleware(inner)

	var demo demoOptions
	for _, opt := range opts {
		opt(&demo)
	}

	// The sandbox gate (when enabled) wraps the whole authenticated /v1/
	// subtree, so a request without a live sandbox key is rejected before
	// the tenant API key is even looked at.
	v1Chain := func() http.Handler {
		chain := authenticator.Middleware(
			m.Middleware(
				middleware.RequestLogger(log)(inner)))
		if demo.v1Gate != nil {
			chain = demo.v1Gate(chain)
		}
		return chain
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handler.Health)
	mux.Handle("GET /metrics", m.Handler())
	if demo.api != nil {
		mux.Handle("/api/", demo.api)
	}
	mux.Handle("/v1/", v1Chain)

	var h http.Handler = mux
	h = middleware.Recover(log)(h)
	if demo.cors != nil {
		h = demo.cors(h)
	}
	return h
}
