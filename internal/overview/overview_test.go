package overview

import (
	"context"
	"testing"
	"time"

	"github.com/nynrathod/inference-guard/internal/admission"
	"github.com/nynrathod/inference-guard/internal/aimd"
	"github.com/nynrathod/inference-guard/internal/metrics"
	"github.com/nynrathod/inference-guard/internal/trafficgen"
)

// stubSignals feeds the AIMD controller a fixed scrape result.
type stubSignals struct {
	signals aimd.Signals
	err     error
}

func (s stubSignals) Scrape(context.Context) (aimd.Signals, error) {
	return s.signals, s.err
}

func newCollector(signals *aimd.Controller, usage func(string) (int64, bool), workers func() map[string]int) *Collector {
	return New(Deps{
		Slots:         8,
		Tenants:       []string{"tenant-a", "tenant-b"},
		Keys:          map[string]string{"dev-key-a": "tenant-a", "dev-key-b": "tenant-b"},
		Budgets:       map[string]int64{"tenant-a": 5000},
		DefaultBudget: 1000,
		SessionTTL:    30 * time.Minute,
		ModelLabel:    "simulated model",
		Admission:     admission.New(8),
		Usage:         usage,
		Signals:       signals,
		Workers:       workers,
	})
}

func TestSnapshotHealthyState(t *testing.T) {
	c := newCollector(nil, func(t string) (int64, bool) { return 120, true }, nil)

	// A served request and a shed request.
	c.Record(metrics.RequestOutcome{Tenant: "tenant-a", Status: 200, Duration: time.Second, HasTTFT: true, TTFT: 300 * time.Millisecond})
	c.Record(metrics.RequestOutcome{Tenant: "tenant-a", Status: 429, Code: "tenant_concurrency_limit", Duration: time.Millisecond, RetryAfter: "1"})
	c.Sample()

	snap := c.Snapshot()

	if snap.State.Text != "Healthy" || snap.State.Saturated || snap.State.Stale {
		t.Fatalf("state = %+v, want Healthy", snap.State)
	}
	if snap.KPIs.Admitted != 1 || snap.KPIs.Shed != 1 {
		t.Fatalf("kpis = %+v, want 1 admitted / 1 shed", snap.KPIs)
	}
	if snap.KPIs.InFlight != 0 {
		t.Fatalf("in flight = %d, want 0", snap.KPIs.InFlight)
	}
	if snap.Server.AIMDEnabled {
		t.Fatal("AIMDEnabled must be false without a controller")
	}
	if len(snap.Tenants) != 2 {
		t.Fatalf("tenants = %d, want 2", len(snap.Tenants))
	}
	tenantA := snap.Tenants[0]
	if tenantA.Name != "tenant-a" || tenantA.UsageTokens != 120 || tenantA.BudgetToken != 5000 {
		t.Fatalf("tenant-a = %+v", tenantA)
	}
	tenantB := snap.Tenants[1]
	if tenantB.BudgetToken != 1000 {
		t.Fatalf("tenant-b budget = %d, want the default 1000", tenantB.BudgetToken)
	}
	if tenantA.Admitted != 1 || tenantA.Shed != 1 {
		t.Fatalf("tenant-a totals = %d/%d", tenantA.Admitted, tenantA.Shed)
	}

	// The recent log holds the shed request with its code, newest first.
	if len(snap.Recent) != 2 {
		t.Fatalf("recent = %d, want 2", len(snap.Recent))
	}
	if snap.Recent[0].Status != 429 || snap.Recent[0].Code != "tenant_concurrency_limit" {
		t.Fatalf("newest entry = %+v, want the 429", snap.Recent[0])
	}

	// Limit history sampled once.
	if got := snap.History["tenant-a"]; len(got) != 1 || got[0] != 8 {
		t.Fatalf("history = %v, want [8]", got)
	}
	if snap.Window != 60 {
		t.Fatalf("window = %d, want 60", snap.Window)
	}

	if len(snap.Demo.Keys) != 2 || snap.Demo.Keys[0].Key != "dev-key-a" {
		t.Fatalf("demo keys = %+v", snap.Demo.Keys)
	}
	if snap.Demo.Model != "simulated model" {
		t.Fatalf("model = %q", snap.Demo.Model)
	}
}

func TestSnapshotSaturatedFromController(t *testing.T) {
	ctl := aimd.New(
		aimd.Config{
			BaseLimit:      8,
			MinLimit:       2,
			Interval:       10 * time.Millisecond,
			StaleAfter:     3,
			QueueDepthHigh: 4,
		},
		stubSignals{signals: aimd.Signals{QueueDepth: 9, HasQueueDepth: true, KVCacheUsage: 0.97, HasKVCache: true}},
		admission.New(8),
		nil, nil,
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ctl.Run(ctx)

	c := newCollector(ctl, nil, nil)

	deadline := time.Now().Add(2 * time.Second)
	for c.Snapshot().State.Text != "Saturated: shedding" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	snap := c.Snapshot()
	if snap.State.Text != "Saturated: shedding" {
		t.Fatalf("state = %+v, want Saturated: shedding", snap.State)
	}
	if snap.State.Reason != "queue_depth" {
		t.Fatalf("reason = %q, want queue_depth", snap.State.Reason)
	}
	if snap.KPIs.ModelQueue != 9 {
		t.Fatalf("model queue = %d, want 9", snap.KPIs.ModelQueue)
	}
	if snap.Signals.KVCacheUse != 0.97 {
		t.Fatalf("kv cache = %v, want 0.97", snap.Signals.KVCacheUse)
	}
	if snap.Server.AIMDEnabled != true {
		t.Fatal("AIMDEnabled = false, want true with a controller")
	}
}

func TestRecentLogIsBoundedAndNewestFirst(t *testing.T) {
	c := newCollector(nil, nil, nil)

	for i := 0; i < recentWindow+5; i++ {
		c.Record(metrics.RequestOutcome{Tenant: "tenant-a", Status: 200, Duration: time.Duration(i) * time.Millisecond})
	}

	snap := c.Snapshot()
	if len(snap.Recent) != recentWindow {
		t.Fatalf("recent = %d, want %d", len(snap.Recent), recentWindow)
	}
	if snap.Recent[0].DurationMS != recentWindow+4 {
		t.Fatalf("newest entry duration = %d, want %d", snap.Recent[0].DurationMS, recentWindow+4)
	}
}

func TestLimitHistoryIsBounded(t *testing.T) {
	c := newCollector(nil, nil, nil)
	for i := 0; i < historyWindow+10; i++ {
		c.Sample()
	}
	snap := c.Snapshot()
	if got := len(snap.History["tenant-a"]); got != historyWindow {
		t.Fatalf("history length = %d, want %d", got, historyWindow)
	}
}

func TestWorkersSurfaceInTenantStats(t *testing.T) {
	c := newCollector(nil, nil, func() map[string]int { return map[string]int{"tenant-b": 3} })
	snap := c.Snapshot()
	if snap.Tenants[1].Workers != 3 {
		t.Fatalf("tenant-b workers = %d, want 3", snap.Tenants[1].Workers)
	}
}

// Compile-time check that the generator's Status satisfies the Workers dep.
var _ = (*trafficgen.Generator)(nil).Status
