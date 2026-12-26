package router_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nynrathod/inference-guard/internal/admission"
	"github.com/nynrathod/inference-guard/internal/auth"
	"github.com/nynrathod/inference-guard/internal/metering"
	"github.com/nynrathod/inference-guard/internal/metrics"
	"github.com/nynrathod/inference-guard/internal/ratelimit"
	"github.com/nynrathod/inference-guard/internal/router"
)

func newTestHandler(upstream http.Handler, tenantLimit int, budgets map[string]int64) http.Handler {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := metrics.New()
	meter := metering.New(
		metering.Options{
			Window:        time.Hour,
			ReserveTokens: 8,
			Budgets:       budgets,
		},
		metering.NewMemoryBudgetStore(time.Hour),
		metering.NoopSink{},
		log,
	)
	return router.New(
		log,
		auth.New(map[string]string{"sk-test": "tenant-a"}, log, m),
		admission.New(tenantLimit),
		nil, // rate limiter disabled in these tests
		m,
		meter,
		upstream,
	)
}

func TestRouterHealthWithoutAuth(t *testing.T) {
	h := newTestHandler(http.NotFoundHandler(), 8, nil)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestRouterExposesMetrics(t *testing.T) {
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := newTestHandler(upstream, 8, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer sk-test")
	h.ServeHTTP(httptest.NewRecorder(), req)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "gateway_requests_total") {
		t.Error("metrics output missing gateway_requests_total")
	}
}

func TestRouterRejectsMissingKey(t *testing.T) {
	h := newTestHandler(http.NotFoundHandler(), 8, nil)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
}

func TestRouterProxiesAuthenticated(t *testing.T) {
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"proxied":true}`))
	})
	h := newTestHandler(upstream, 8, nil)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer sk-test")

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "proxied") {
		t.Errorf("body = %q, want proxied payload", rec.Body.String())
	}
}

func TestRouterRejectsOverLimit(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		<-release
		w.WriteHeader(http.StatusOK)
	})
	h := newTestHandler(upstream, 1, nil)

	firstDone := make(chan int, 1)
	go func() {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		req.Header.Set("Authorization", "Bearer sk-test")
		h.ServeHTTP(rec, req)
		firstDone <- rec.Code
	}()

	<-started

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer sk-test")
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Error("Retry-After header missing")
	}
	if !strings.Contains(rec.Body.String(), "tenant_concurrency_limit") {
		t.Errorf("body = %q, want tenant_concurrency_limit envelope", rec.Body.String())
	}

	close(release)
	if code := <-firstDone; code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", code)
	}
}

func TestRouterRejectsOverBudget(t *testing.T) {
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	// ReserveTokens is 8, so a 4-token budget rejects any request.
	h := newTestHandler(upstream, 8, map[string]int64{"tenant-a": 4})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer sk-test")
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Error("Retry-After header missing")
	}
	if !strings.Contains(rec.Body.String(), "tenant_budget_exhausted") {
		t.Errorf("body = %q, want tenant_budget_exhausted envelope", rec.Body.String())
	}
}

func TestRouterRateLimitsRequests(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := metrics.New()
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	meter := metering.New(
		metering.Options{Window: time.Hour, ReserveTokens: 8},
		metering.NewMemoryBudgetStore(time.Hour),
		metering.NoopSink{},
		log,
	)
	h := router.New(
		log,
		auth.New(map[string]string{"sk-test": "tenant-a"}, log, m),
		admission.New(8),
		ratelimit.New(1, 1), // one request per second, no burst headroom
		m,
		meter,
		upstream,
	)

	do := func() int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		req.Header.Set("Authorization", "Bearer sk-test")
		h.ServeHTTP(rec, req)
		return rec.Code
	}

	if code := do(); code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", code)
	}
	if code := do(); code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429 (rate limited)", code)
	}
}

func TestRouterWithOptionsKeepsProductionPathIntact(t *testing.T) {
	// With options set, /v1 must require BOTH the sandbox key and the API
	// key, while /api is served by the demo handler.
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := metrics.New()
	meter := metering.New(metering.Options{Window: time.Hour, ReserveTokens: 8},
		metering.NewMemoryBudgetStore(time.Hour), metering.NoopSink{}, log)

	demoCalled := false
	demoAPI := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		demoCalled = true
	})

	v1Gate := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Sandbox-Key") == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}

	corsCalled := false
	cors := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			corsCalled = true
			next.ServeHTTP(w, r)
		})
	}

	h := router.New(
		log,
		auth.New(map[string]string{"sk-test": "tenant-a"}, log, m),
		admission.New(8),
		nil,
		m,
		meter,
		upstream,
		router.WithDemoAPI(demoAPI),
		router.WithV1Gate(v1Gate),
		router.WithCORS(cors),
	)

	// /v1 without the sandbox key: rejected by the gate.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer sk-test")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status without sandbox key = %d, want 401", rec.Code)
	}

	// /v1 with both keys: proxied.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer sk-test")
	req.Header.Set("X-Sandbox-Key", "live-key")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status with both keys = %d, want 200", rec.Code)
	}

	// /api routes to the demo handler.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/traffic", nil))
	if rec.Code != http.StatusOK || !demoCalled {
		t.Fatalf("demo api not served: code=%d called=%v", rec.Code, demoCalled)
	}
	if !corsCalled {
		t.Fatal("CORS middleware was not applied")
	}

	// /healthz stays open.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz = %d, want 200", rec.Code)
	}
}

func TestRouterWithoutOptionsUnchanged(t *testing.T) {
	// No options: the pre-demo behaviour, including 401 on missing keys.
	upstream := http.NotFoundHandler()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := metrics.New()
	meter := metering.New(metering.Options{Window: time.Hour, ReserveTokens: 8},
		metering.NewMemoryBudgetStore(time.Hour), metering.NoopSink{}, log)
	h := router.New(log, auth.New(map[string]string{"sk-test": "tenant-a"}, log, m),
		admission.New(8), nil, m, meter, upstream)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/overview", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("api without demo = %d, want 404", rec.Code)
	}
}
