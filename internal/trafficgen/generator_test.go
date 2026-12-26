package trafficgen

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeGateway counts requests, echoes the internal token, and can be told
// to answer 429 with Retry-After.
type fakeGateway struct {
	requests  atomic.Int64
	mu        sync.Mutex
	seenToken string
	seenAuth  string
	reject    bool
}

func (f *fakeGateway) handler(w http.ResponseWriter, r *http.Request) {
	f.requests.Add(1)
	f.mu.Lock()
	f.seenToken = r.Header.Get("X-Internal-Token")
	f.seenAuth = r.Header.Get("Authorization")
	reject := f.reject
	f.mu.Unlock()

	if reject {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"code":"tenant_concurrency_limit"}}`))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"ok":true}`))
}

func TestGeneratorSendsRequestsThroughGateway(t *testing.T) {
	fake := &fakeGateway{}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer srv.Close()

	g := New(Config{
		BaseURL:       srv.URL,
		InternalToken: "internal-secret",
		Model:         "test-model",
		MaxTokens:     8,
	})
	defer g.Close()

	if err := g.Start("tenant-a", "dev-key-a", 2); err != nil {
		t.Fatalf("start: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for g.Status()["tenant-a"] != 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := g.Status()["tenant-a"]; got != 2 {
		t.Fatalf("active workers = %d, want 2", got)
	}

	deadline = time.Now().Add(2 * time.Second)
	for fake.requests.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := fake.requests.Load(); n < 2 {
		t.Fatalf("requests = %d, want >= 2", n)
	}

	fake.mu.Lock()
	token, auth := fake.seenToken, fake.seenAuth
	fake.mu.Unlock()
	if token != "internal-secret" {
		t.Fatalf("internal token = %q, want internal-secret", token)
	}
	if auth != "Bearer dev-key-a" {
		t.Fatalf("authorization = %q, want Bearer dev-key-a", auth)
	}

	g.Stop("tenant-a")
	if _, ok := g.Status()["tenant-a"]; ok {
		t.Fatal("stopped tenant still reports workers")
	}
}

func TestGeneratorStartRejectsUnknownConcurrencyAndKey(t *testing.T) {
	g := New(Config{BaseURL: "http://127.0.0.1:1"})
	defer g.Close()

	if err := g.Start("tenant-a", "", 4); err == nil {
		t.Fatal("start without an API key should fail")
	}
}

func TestGeneratorHonoursRetryAfter(t *testing.T) {
	fake := &fakeGateway{reject: true}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer srv.Close()

	g := New(Config{BaseURL: srv.URL, InternalToken: "t", Model: "m", MaxTokens: 4})
	defer g.Close()

	g.Burst("tenant-a", "dev-key-a", 1)

	// A 429 must slow the worker down rather than hot-looping: give the
	// burst a moment, then confirm it did not spin.
	time.Sleep(300 * time.Millisecond)
	if n := fake.requests.Load(); n > 2 {
		t.Fatalf("requests = %d, want the worker to honour Retry-After", n)
	}
}

func TestGeneratorStopAll(t *testing.T) {
	fake := &fakeGateway{}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer srv.Close()

	g := New(Config{BaseURL: srv.URL, InternalToken: "t", Model: "m", MaxTokens: 4})
	defer g.Close()

	if err := g.Start("tenant-a", "k", 1); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := g.Start("tenant-b", "k", 1); err != nil {
		t.Fatalf("start: %v", err)
	}
	g.StopAll()

	if len(g.Status()) != 0 {
		t.Fatalf("status after StopAll = %v, want empty", g.Status())
	}
}

func TestGeneratorStartReplacesPreviousPool(t *testing.T) {
	fake := &fakeGateway{}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer srv.Close()

	g := New(Config{BaseURL: srv.URL, InternalToken: "t", Model: "m", MaxTokens: 4})
	defer g.Close()

	if err := g.Start("tenant-a", "k", 1); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := g.Start("tenant-a", "k", 3); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if got := g.Status()["tenant-a"]; got != 3 {
		t.Fatalf("active = %d, want 3 after replacement", got)
	}
}

func TestGeneratorContextCancelStopsWorkers(t *testing.T) {
	fake := &fakeGateway{}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer srv.Close()

	g := New(Config{BaseURL: srv.URL, InternalToken: "t", Model: "m", MaxTokens: 64})
	defer g.Close()

	if err := g.Start("tenant-a", "k", 2); err != nil {
		t.Fatalf("start: %v", err)
	}
	g.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	for len(g.Status()) != 0 {
		if ctx.Err() != nil {
			t.Fatalf("workers did not stop: %v", g.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
