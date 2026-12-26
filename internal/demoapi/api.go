// Package demoapi is the HTTP surface of the browser console: sandbox key
// minting, the single overview snapshot the console polls, and the traffic
// controls that drive the in-process load generator. Every route is mounted
// behind the router's sandbox gate except the mint endpoint itself, which
// is throttled per origin instead; there are no accounts and no database —
// all state is the gateway's own in-memory truth.
package demoapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/nynrathod/inference-guard/internal/apierror"
	"github.com/nynrathod/inference-guard/internal/overview"
	"github.com/nynrathod/inference-guard/internal/sandbox"
	"github.com/nynrathod/inference-guard/internal/trafficgen"
)

// Rate budgets for the demo API, per session key. The console polls the
// overview once per second, so its budget has generous headroom; traffic
// control is intentionally tighter so the buttons cannot be scripted into
// an accidental denial of service against the demo deployment.
const (
	overviewPerMinute = 120
	trafficPerMinute  = 30
	maxTrafficBody    = 4 << 10 // 4 KiB is plenty for {"action":...}
)

// Deps wires the demo API to the gateway's components.
type Deps struct {
	Log       *slog.Logger
	Store     *sandbox.Store
	Gate      *sandbox.Gate
	Collector *overview.Collector
	Traffic   *trafficgen.Generator
	// TenantKeys maps tenant -> API key, resolved from the configured demo
	// keys; only these tenants can be driven by the traffic controls.
	TenantKeys map[string]string
}

// Handler returns the mounted /api/ handler.
func Handler(d Deps) http.Handler {
	if d.Log == nil {
		d.Log = slog.Default()
	}
	overviewLimit := sandbox.NewRateLimiter(overviewPerMinute)
	trafficLimit := sandbox.NewRateLimiter(trafficPerMinute)

	perSession := func(limit *sandbox.RateLimiter, next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, ok := sandbox.TokenFromContext(r.Context())
			if !ok || !limit.Allow(token) {
				w.Header().Set("Retry-After", "60")
				apierror.Write(w, http.StatusTooManyRequests, "sandbox_error", "demo_api_rate_limited",
					"too many demo API calls from this session, slow down")
				return
			}
			next.ServeHTTP(w, r)
		})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/sandbox/session", d.mint)

	// The gate checks the sandbox key; the per-session limiter sits inside it.
	gated := func(limit *sandbox.RateLimiter, h http.HandlerFunc) http.Handler {
		return d.Gate.Middleware(perSession(limit, h))
	}
	mux.Handle("GET /api/overview", gated(overviewLimit, d.overview))
	mux.Handle("POST /api/traffic", gated(trafficLimit, d.traffic))
	return mux
}

// mint hands out a fresh sandbox key. It is the only open endpoint: the
// per-origin throttle (inside the store) plus the optional deployment PIN
// keep it from being abused, and the key itself expires shortly.
func (d Deps) mint(w http.ResponseWriter, r *http.Request) {
	if d.Gate.HasPin() {
		if r.Header.Get(sandbox.HeaderPin) == "" {
			apierror.Write(w, http.StatusUnauthorized, "sandbox_error", sandbox.CodePinNeeded,
				"this sandbox is PIN protected, send X-Sandbox-Pin")
			return
		}
		if !d.Gate.CheckPin(r) {
			apierror.Write(w, http.StatusUnauthorized, "sandbox_error", sandbox.CodePinInvalid,
				"the sandbox PIN is incorrect")
			return
		}
	}

	session, err := d.Store.Mint(sandbox.ClientIP(r))
	switch {
	case errors.Is(err, sandbox.ErrThrottled):
		w.Header().Set("Retry-After", "60")
		apierror.Write(w, http.StatusTooManyRequests, "sandbox_error", "sandbox_mint_throttled",
			"too many keys minted from this address in the last minute, retry shortly")
		return
	case errors.Is(err, sandbox.ErrFull):
		w.Header().Set("Retry-After", "60")
		apierror.Write(w, http.StatusTooManyRequests, "sandbox_error", "sandbox_full",
			"the sandbox is at capacity, retry shortly")
		return
	case err != nil:
		d.Log.Error("sandbox mint failed", "error", err)
		apierror.Write(w, http.StatusInternalServerError, "api_error", "internal_error",
			"could not mint a sandbox key")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"token":       session.Token,
		"created_at":  session.CreatedAt,
		"expires_at":  session.ExpiresAt,
		"ttl_seconds": int(session.TTL().Seconds()),
	})
}

// overview serves the console's single source of truth snapshot.
func (d Deps) overview(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, d.Collector.Snapshot())
}

// trafficRequest is the traffic control envelope.
type trafficRequest struct {
	Action      string `json:"action"` // start | burst | stop
	Tenant      string `json:"tenant"`
	Concurrency int    `json:"concurrency"` // start: workers to run
	Count       int    `json:"count"`       // burst: one-shot requests
}

// traffic drives the in-process load generator: start a flood, fire a
// burst, or stop everything. Every generated request still travels the real
// gateway chain, so the console shows honest outcomes.
func (d Deps) traffic(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxTrafficBody+1))
	if err != nil || len(body) > maxTrafficBody {
		apierror.Write(w, http.StatusBadRequest, "invalid_request_error", "invalid_body",
			"could not read the traffic request")
		return
	}
	var req trafficRequest
	if err := json.Unmarshal(body, &req); err != nil {
		apierror.Write(w, http.StatusBadRequest, "invalid_request_error", "invalid_body",
			"the traffic request must be JSON")
		return
	}

	switch req.Action {
	case "start":
		d.startTraffic(w, req)
	case "burst":
		d.burstTraffic(w, req)
	case "stop":
		d.stopTraffic(w, req)
	default:
		apierror.Write(w, http.StatusBadRequest, "invalid_request_error", "invalid_action",
			"action must be one of start, burst, stop")
	}
}

func (d Deps) startTraffic(w http.ResponseWriter, req trafficRequest) {
	key, known := d.TenantKeys[req.Tenant]
	if !known {
		apierror.Write(w, http.StatusBadRequest, "invalid_request_error", "unknown_tenant",
			"the traffic generator can only drive the configured demo tenants")
		return
	}
	if req.Concurrency < 1 {
		req.Concurrency = d.Traffic.MaxConcurrency()
	}
	if err := d.Traffic.Start(req.Tenant, key, req.Concurrency); err != nil {
		apierror.Write(w, http.StatusBadRequest, "invalid_request_error", "traffic_start_failed",
			err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"active": d.Traffic.Status()})
}

func (d Deps) burstTraffic(w http.ResponseWriter, req trafficRequest) {
	key, known := d.TenantKeys[req.Tenant]
	if !known {
		apierror.Write(w, http.StatusBadRequest, "invalid_request_error", "unknown_tenant",
			"the traffic generator can only drive the configured demo tenants")
		return
	}
	if req.Count < 1 {
		req.Count = 1
	}
	d.Traffic.Burst(req.Tenant, key, req.Count)
	writeJSON(w, http.StatusOK, map[string]any{"active": d.Traffic.Status()})
}

func (d Deps) stopTraffic(w http.ResponseWriter, req trafficRequest) {
	if req.Tenant == "" || req.Tenant == "*" {
		d.Traffic.StopAll()
	} else if _, known := d.TenantKeys[req.Tenant]; !known {
		apierror.Write(w, http.StatusBadRequest, "invalid_request_error", "unknown_tenant",
			"unknown tenant")
		return
	} else {
		d.Traffic.Stop(req.Tenant)
	}
	writeJSON(w, http.StatusOK, map[string]any{"active": d.Traffic.Status()})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(payload)
}
