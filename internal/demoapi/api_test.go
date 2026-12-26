package demoapi

import (
        "encoding/json"
        "net/http"
        "net/http/httptest"
        "strings"
        "testing"
        "time"

        "github.com/nynrathod/inference-guard/internal/admission"
        "github.com/nynrathod/inference-guard/internal/overview"
        "github.com/nynrathod/inference-guard/internal/sandbox"
        "github.com/nynrathod/inference-guard/internal/trafficgen"
)

// newTestAPI builds a Handler with an isolated sandbox and a traffic
// generator pointed at a stub gateway that just counts requests.
func newTestAPI(t *testing.T, pin string, gatewayURL string) (http.Handler, *trafficgen.Generator, *overview.Collector) {
        t.Helper()

        store := sandbox.NewStore(time.Hour, 10, 50)
        gate := sandbox.NewGate(store, "", pin)

        requests := 0
        _ = requests // counted by the generator tests below via Status()

        gen := trafficgen.New(trafficgen.Config{
                BaseURL:       gatewayURL,
                InternalToken: "",
                Model:         "test",
                MaxTokens:     4,
        })
        t.Cleanup(gen.Close)

        collector := overview.New(overview.Deps{
                Slots:         8,
                Tenants:       []string{"tenant-a", "tenant-b"},
                Keys:          map[string]string{"dev-key-a": "tenant-a", "dev-key-b": "tenant-b"},
                DefaultBudget: 1000,
                SessionTTL:    time.Hour,
                ModelLabel:    "test",
                Admission:     admission.New(8),
        })

        h := Handler(Deps{
                Store:     store,
                Gate:      gate,
                Collector: collector,
                Traffic:   gen,
                TenantKeys: map[string]string{
                        "tenant-a": "dev-key-a",
                        "tenant-b": "dev-key-b",
                },
        })
        return h, gen, collector
}

func mintSession(t *testing.T, h http.Handler, pin string) string {
        t.Helper()
        rec := httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodPost, "/api/sandbox/session", nil)
        if pin != "" {
                req.Header.Set("X-Sandbox-Pin", pin)
        }
        h.ServeHTTP(rec, req)
        if rec.Code != http.StatusOK {
                t.Fatalf("mint status = %d body=%s, want 200", rec.Code, rec.Body.String())
        }
        var body struct {
                Token      string `json:"token"`
                TTLSeconds int    `json:"ttl_seconds"`
        }
        if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
                t.Fatalf("mint body: %v", err)
        }
        if body.Token == "" || body.TTLSeconds <= 0 {
                t.Fatalf("mint = %+v", body)
        }
        return body.Token
}

func TestMintAndGate(t *testing.T) {
        h, _, _ := newTestAPI(t, "", "http://127.0.0.1:1")
        token := mintSession(t, h, "")

        // Overview without the key: 401 with the missing-key code.
        rec := httptest.NewRecorder()
        h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/overview", nil))
        if rec.Code != http.StatusUnauthorized {
                t.Fatalf("overview without key = %d, want 401", rec.Code)
        }
        if !strings.Contains(rec.Body.String(), sandbox.CodeMissing) {
                t.Fatalf("body = %s, want code %s", rec.Body.String(), sandbox.CodeMissing)
        }

        // With the key: the full snapshot.
        rec = httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodGet, "/api/overview", nil)
        req.Header.Set(sandbox.HeaderKey, token)
        h.ServeHTTP(rec, req)
        if rec.Code != http.StatusOK {
                t.Fatalf("overview with key = %d, want 200", rec.Code)
        }
        if !strings.Contains(rec.Body.String(), `"tenant-a"`) {
                t.Fatalf("overview body missing tenant-a: %s", rec.Body.String())
        }
}

func TestMintRequiresPinWhenConfigured(t *testing.T) {
        h, _, _ := newTestAPI(t, "open-sesame", "http://127.0.0.1:1")

        rec := httptest.NewRecorder()
        h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/sandbox/session", nil))
        if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), sandbox.CodePinNeeded) {
                t.Fatalf("mint without pin = %d %s", rec.Code, rec.Body.String())
        }

        rec = httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodPost, "/api/sandbox/session", nil)
        req.Header.Set("X-Sandbox-Pin", "wrong")
        h.ServeHTTP(rec, req)
        if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), sandbox.CodePinInvalid) {
                t.Fatalf("mint with wrong pin = %d %s", rec.Code, rec.Body.String())
        }

        mintSession(t, h, "open-sesame")
}

func TestMintIsThrottledPerOrigin(t *testing.T) {
        // The default store allows far more than one; tighten via a dedicated
        // store to keep this test independent of config defaults.
        store := sandbox.NewStore(time.Hour, 10, 1)
        gate := sandbox.NewGate(store, "", "")
        collector := overview.New(overview.Deps{Slots: 8, SessionTTL: time.Hour})
        gen := trafficgen.New(trafficgen.Config{BaseURL: "http://127.0.0.1:1"})
        t.Cleanup(gen.Close)
        h2 := Handler(Deps{Store: store, Gate: gate, Collector: collector, Traffic: gen,
                TenantKeys: map[string]string{}})

        mintSession(t, h2, "")
        rec := httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodPost, "/api/sandbox/session", nil)
        h2.ServeHTTP(rec, req)
        if rec.Code != http.StatusTooManyRequests {
                t.Fatalf("second mint from the same origin = %d, want 429", rec.Code)
        }
        if !strings.Contains(rec.Body.String(), "sandbox_mint_throttled") {
                t.Fatalf("body = %s", rec.Body.String())
        }
        if rec.Header().Get("Retry-After") == "" {
                t.Fatal("throttled mint must carry Retry-After")
        }
}

func TestTrafficControlsValidateInput(t *testing.T) {
        h, _, _ := newTestAPI(t, "", "http://127.0.0.1:1")
        token := mintSession(t, h, "")

        post := func(body string) *httptest.ResponseRecorder {
                rec := httptest.NewRecorder()
                req := httptest.NewRequest(http.MethodPost, "/api/traffic", strings.NewReader(body))
                req.Header.Set(sandbox.HeaderKey, token)
                h.ServeHTTP(rec, req)
                return rec
        }

        if rec := post(`{"action":"nope"}`); rec.Code != http.StatusBadRequest {
                t.Fatalf("unknown action = %d, want 400", rec.Code)
        }
        if rec := post(`{"action":"start","tenant":"nobody"}`); rec.Code != http.StatusBadRequest {
                t.Fatalf("unknown tenant = %d, want 400", rec.Code)
        }
        if rec := post(`not json`); rec.Code != http.StatusBadRequest {
                t.Fatalf("invalid body = %d, want 400", rec.Code)
        }
}

func TestTrafficStopAll(t *testing.T) {
        // A stub gateway that blocks requests until the test ends, so started
        // workers are actually in flight when Stop is called.
        block := make(chan struct{})
        t.Cleanup(func() { close(block) })
        srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
                <-block
                w.WriteHeader(http.StatusOK)
        }))
        defer srv.Close()

        h, gen, _ := newTestAPI(t, "", srv.URL)
        token := mintSession(t, h, "")

        rec := httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodPost, "/api/traffic",
                strings.NewReader(`{"action":"start","tenant":"tenant-a","concurrency":2}`))
        req.Header.Set(sandbox.HeaderKey, token)
        h.ServeHTTP(rec, req)
        if rec.Code != http.StatusOK {
                t.Fatalf("start = %d %s", rec.Code, rec.Body.String())
        }

        deadline := time.Now().Add(2 * time.Second)
        for len(gen.Status()) == 0 && time.Now().Before(deadline) {
                time.Sleep(5 * time.Millisecond)
        }
        if gen.Status()["tenant-a"] == 0 {
                t.Fatal("no workers started")
        }

        // stop with "*" clears the board.
        rec = httptest.NewRecorder()
        req = httptest.NewRequest(http.MethodPost, "/api/traffic",
                strings.NewReader(`{"action":"stop","tenant":"*"}`))
        req.Header.Set(sandbox.HeaderKey, token)
        h.ServeHTTP(rec, req)
        if rec.Code != http.StatusOK {
                t.Fatalf("stop = %d %s", rec.Code, rec.Body.String())
        }

        deadline = time.Now().Add(2 * time.Second)
        for len(gen.Status()) != 0 && time.Now().Before(deadline) {
                time.Sleep(5 * time.Millisecond)
        }
        if len(gen.Status()) != 0 {
                t.Fatalf("workers after stop = %v, want none", gen.Status())
        }
}

func TestTrafficEndpointRateLimited(t *testing.T) {
        h, _, _ := newTestAPI(t, "", "http://127.0.0.1:1")
        token := mintSession(t, h, "")

        throttled := func() bool {
                rec := httptest.NewRecorder()
                req := httptest.NewRequest(http.MethodPost, "/api/traffic",
                        strings.NewReader(`{"action":"stop","tenant":"*"}`))
                req.Header.Set(sandbox.HeaderKey, token)
                h.ServeHTTP(rec, req)
                return rec.Code == http.StatusTooManyRequests
        }
        for i := 0; i < trafficPerMinute; i++ {
                if throttled() {
                        t.Fatalf("throttled after %d calls, budget is %d", i, trafficPerMinute)
                }
        }
        if !throttled() {
                t.Fatalf("traffic budget of %d was not enforced", trafficPerMinute)
        }
}
