// Package overview aggregates the gateway's own live state — admission
// counts, AIMD decisions, metered usage and recent request outcomes — into
// the single snapshot the demo console polls. It reads the same in-memory
// structures the request path uses (never a second copy of the truth) and
// keeps short ring buffers: per-tenant concurrency-limit history for the
// chart and the tail of recent request outcomes for the log.
package overview

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/nynrathod/inference-guard/internal/admission"
	"github.com/nynrathod/inference-guard/internal/aimd"
	"github.com/nynrathod/inference-guard/internal/metrics"
)

// Deps wires the collector to the gateway's real components. Usage, Signals
// and Traffic may be nil; the snapshot then reports those sections as
// unavailable instead of guessing.
type Deps struct {
	// Slots is the base per-tenant concurrency the demo displays.
	Slots int
	// Tenants are the tenants visible in the demo, sorted on construction.
	Tenants []string
	// Keys maps API key -> tenant for the playground's key picker.
	Keys map[string]string
	// Budgets maps tenant -> window token budget; 0 means unlimited.
	Budgets map[string]int64
	// DefaultBudget applies to tenants absent from Budgets.
	DefaultBudget int64
	// SessionTTL is echoed to the UI so it can count the sandbox key down.
	SessionTTL time.Duration
	// ModelLabel names the backing model server in the UI.
	ModelLabel string

	Admission *admission.Controller
	// Usage reports a tenant's tokens spent in the current budget window.
	Usage   func(tenant string) (int64, bool)
	Signals *aimd.Controller
	// Workers reports active traffic-generator workers per tenant.
	Workers func() map[string]int
}

// Snapshot is the complete, versioned contract of the demo console API.
// The React app mirrors this shape in src/types/api.ts; keep the two in
// sync when fields change.
type Snapshot struct {
	Server  ServerInfo         `json:"server"`
	State   StateInfo          `json:"state"`
	KPIs    KPIs               `json:"kpis"`
	Signals SignalsInfo        `json:"signals"`
	Tenants []TenantStats      `json:"tenants"`
	History map[string][]int64 `json:"limit_history"`
	Window  int                `json:"history_window_seconds"`
	Recent  []RequestLogEntry  `json:"recent"`
	Demo    DemoInfo           `json:"demo"`
}

// ServerInfo describes the gateway process itself.
type ServerInfo struct {
	UpSeconds      int64 `json:"up_seconds"`
	AIMDEnabled    bool  `json:"aimd_enabled"`
	Slots          int   `json:"slots"`
	SessionTTLSecs int   `json:"session_ttl_seconds"`
}

// StateInfo is the headline state pill: Healthy, Saturated: shedding, or
// Signals stale (the controller is blind and holding limits).
type StateInfo struct {
	Text      string `json:"text"`
	Saturated bool   `json:"saturated"`
	Stale     bool   `json:"stale"`
	Reason    string `json:"reason,omitempty"`
}

// KPIs are the four headline numbers of the console.
type KPIs struct {
	InFlight   int   `json:"in_flight"`
	Admitted   int64 `json:"admitted"`
	Shed       int64 `json:"shed"`
	ModelQueue int64 `json:"model_queue"`
}

// SignalsInfo exposes the raw saturation signals behind the state decision.
// The has-flags distinguish "observed as zero" from "not exposed".
type SignalsInfo struct {
	QueueDepth float64 `json:"queue_depth,omitempty"`
	KVCacheUse float64 `json:"kv_cache_usage,omitempty"`
	TTFTP95MS  float64 `json:"ttft_p95_ms,omitempty"`
	HasQueue   bool    `json:"has_queue_depth"`
	HasKVCache bool    `json:"has_kv_cache"`
	HasTTFT    bool    `json:"has_ttft"`
}

// TenantStats is one tenant card in the console.
type TenantStats struct {
	Name        string `json:"name"`
	InFlight    int    `json:"in_flight"`
	Limit       int    `json:"limit"`
	Slots       int    `json:"slots"`
	UsageTokens int64  `json:"usage_tokens"`
	BudgetToken int64  `json:"budget_tokens"`
	Admitted    int64  `json:"admitted"`
	Shed        int64  `json:"shed"`
	Workers     int    `json:"workers"`
}

// RequestLogEntry is one recent completed request on the inference path.
type RequestLogEntry struct {
	Tenant     string `json:"tenant"`
	Status     int    `json:"status"`
	Code       string `json:"code,omitempty"`
	DurationMS int64  `json:"duration_ms"`
	TTFTMS     int64  `json:"ttft_ms,omitempty"`
	RetryAfter string `json:"retry_after,omitempty"`
}

// DemoInfo tells the playground which demo keys exist and what model is
// behind the gateway.
type DemoInfo struct {
	Keys  []DemoKey `json:"keys"`
	Model string    `json:"model"`
}

// DemoKey is one public demo credential in the key picker.
type DemoKey struct {
	Key    string `json:"key"`
	Tenant string `json:"tenant"`
}

// historyWindow is the length of the limit-history ring, one sample per
// second; it matches the console chart's "last 60 s" axis.
const historyWindow = 60

// recentWindow is how many request outcomes the log keeps, newest first.
const recentWindow = 8

type tenantTotals struct {
	admitted int64
	shed     int64
}

// Collector is the single source of truth the demo API serves.
type Collector struct {
	deps    Deps
	started time.Time

	mu      sync.Mutex
	history map[string][]int64
	recent  []RequestLogEntry
	totals  map[string]*tenantTotals
	grand   tenantTotals
}

// New returns a Collector over the given dependencies.
func New(deps Deps) *Collector {
	if deps.Slots < 1 {
		deps.Slots = 1
	}
	tenants := append([]string(nil), deps.Tenants...)
	sort.Strings(tenants)
	deps.Tenants = tenants

	history := make(map[string][]int64, len(tenants))
	for _, tenant := range tenants {
		history[tenant] = make([]int64, 0, historyWindow)
	}
	return &Collector{
		deps:    deps,
		started: time.Now(),
		history: history,
		recent:  make([]RequestLogEntry, 0, recentWindow),
		totals:  make(map[string]*tenantTotals),
	}
}

// Record ingests one completed request from the metrics middleware. It is
// called on the hot path, so it only copies into the ring buffers.
func (c *Collector) Record(o metrics.RequestOutcome) {
	entry := RequestLogEntry{
		Tenant:     o.Tenant,
		Status:     o.Status,
		Code:       o.Code,
		DurationMS: o.Duration.Milliseconds(),
		TTFTMS:     o.TTFT.Milliseconds(),
		RetryAfter: o.RetryAfter,
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.recent = append(c.recent, entry)
	if len(c.recent) > recentWindow {
		c.recent = c.recent[len(c.recent)-recentWindow:]
	}

	t := c.totals[o.Tenant]
	if t == nil {
		t = &tenantTotals{}
		c.totals[o.Tenant] = t
	}
	switch {
	case o.Status >= 200 && o.Status < 300:
		t.admitted++
		c.grand.admitted++
	case o.Status == httpStatusTooManyRequests:
		t.shed++
		c.grand.shed++
	}
}

// Sample captures one point of the per-tenant limit history. It runs once
// per second from Run; keeping it exported makes the sampling testable.
func (c *Collector) Sample() {
	if c.deps.Admission == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for tenant, ring := range c.history {
		limit := int64(c.deps.Admission.Limit(tenant))
		ring = append(ring, limit)
		if len(ring) > historyWindow {
			ring = ring[len(ring)-historyWindow:]
		}
		c.history[tenant] = ring
	}
}

// SetWorkers swaps the live-worker reporter after construction, once the
// traffic generator exists. Safe for concurrent use.
func (c *Collector) SetWorkers(workers func() map[string]int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deps.Workers = workers
}

// Run samples the limit history until the context is cancelled. The
// interval matches the console's 1 s poll so the chart advances one point
// per poll.
func (c *Collector) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.Sample()
		}
	}
}

// Snapshot builds the full console payload from the live components.
func (c *Collector) Snapshot() Snapshot {
	inFlight := 0
	perTenantInFlight := map[string]int{}
	if c.deps.Admission != nil {
		perTenantInFlight = c.deps.Admission.Snapshot()
		for _, n := range perTenantInFlight {
			inFlight += n
		}
	}

	state := StateInfo{Text: "Healthy"}
	signals := SignalsInfo{}
	var modelQueue int64
	if c.deps.Signals != nil {
		st := c.deps.Signals.State()
		signals = SignalsInfo{
			QueueDepth: st.QueueDepth,
			KVCacheUse: st.KVCacheUsage,
			TTFTP95MS:  st.TTFTP95 * 1000,
			HasQueue:   st.HasQueueDepth,
			HasKVCache: st.HasKVCache,
			HasTTFT:    st.HasTTFT,
		}
		modelQueue = int64(st.QueueDepth)
		state.Saturated = st.Saturated
		state.Stale = st.Stale
		state.Reason = st.Reason
		switch {
		case st.Stale:
			state.Text = "Signals stale"
		case st.Saturated:
			state.Text = "Saturated: shedding"
		}
	}

	c.mu.Lock()
	grand := c.grand
	recent := append([]RequestLogEntry(nil), c.recent...)
	// The log reads newest first; the ring stores oldest first.
	for i, j := 0, len(recent)-1; i < j; i, j = i+1, j-1 {
		recent[i], recent[j] = recent[j], recent[i]
	}
	totals := make(map[string]tenantTotals, len(c.totals))
	for tenant, t := range c.totals {
		totals[tenant] = *t
	}
	history := make(map[string][]int64, len(c.history))
	for tenant, ring := range c.history {
		history[tenant] = append([]int64(nil), ring...)
	}
	workers := c.deps.Workers
	c.mu.Unlock()

	tenants := make([]TenantStats, 0, len(c.deps.Tenants))
	for _, tenant := range c.deps.Tenants {
		stats := TenantStats{
			Name:     tenant,
			InFlight: perTenantInFlight[tenant],
			Slots:    c.deps.Slots,
		}
		if c.deps.Admission != nil {
			stats.Limit = c.deps.Admission.Limit(tenant)
		}
		if c.deps.Usage != nil {
			if used, ok := c.deps.Usage(tenant); ok {
				stats.UsageTokens = used
			}
		}
		if budget, ok := c.deps.Budgets[tenant]; ok {
			stats.BudgetToken = budget
		} else {
			stats.BudgetToken = c.deps.DefaultBudget
		}
		if t, ok := totals[tenant]; ok {
			stats.Admitted = t.admitted
			stats.Shed = t.shed
		}
		if workers != nil {
			stats.Workers = workers()[tenant]
		}
		tenants = append(tenants, stats)
	}

	keys := make([]DemoKey, 0, len(c.deps.Keys))
	for key, tenant := range c.deps.Keys {
		keys = append(keys, DemoKey{Key: key, Tenant: tenant})
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Tenant != keys[j].Tenant {
			return keys[i].Tenant < keys[j].Tenant
		}
		return keys[i].Key < keys[j].Key
	})

	return Snapshot{
		Server: ServerInfo{
			UpSeconds:      int64(time.Since(c.started).Seconds()),
			AIMDEnabled:    c.deps.Signals != nil,
			Slots:          c.deps.Slots,
			SessionTTLSecs: int(c.deps.SessionTTL.Seconds()),
		},
		State:   state,
		KPIs:    KPIs{InFlight: inFlight, Admitted: grand.admitted, Shed: grand.shed, ModelQueue: modelQueue},
		Signals: signals,
		Tenants: tenants,
		History: history,
		Window:  historyWindow,
		Recent:  recent,
		Demo:    DemoInfo{Keys: keys, Model: c.deps.ModelLabel},
	}
}

const httpStatusTooManyRequests = 429
