package mockvllm

import (
        "context"
        "encoding/json"
        "fmt"
        "io"
        "net/http"
        "net/http/httptest"
        "strings"
        "sync"
        "testing"
        "time"
)

// newTestServer returns a fast mock server (1ms delays) plus its handler.
func newTestServer(t *testing.T) *Server {
        t.Helper()
        return New(Config{
                Addr:                  "127.0.0.1:0",
                Model:                 "test-mock",
                TTFT:                  2 * time.Millisecond,
                TokenDelay:            time.Millisecond,
                SaturationConcurrency: 4,
                MaxTokens:             64,
        }, nil)
}

func chatBody(prompt string, maxTokens int64, stream, includeUsage bool) io.Reader {
        opts := ""
        if includeUsage {
                opts = `,"stream_options":{"include_usage":true}`
        }
        return strings.NewReader(fmt.Sprintf(
                `{"model":"test-mock","messages":[{"role":"user","content":%q}],"max_tokens":%d,"stream":%v%s}`,
                prompt, maxTokens, stream, opts))
}

func TestChatNonStreamingReturnsUsage(t *testing.T) {
        s := newTestServer(t)

        rec := httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", chatBody("Explain load shedding.", 16, false, false))
        s.Handler().ServeHTTP(rec, req)

        if rec.Code != http.StatusOK {
                t.Fatalf("status = %d, want 200", rec.Code)
        }
        var body struct {
                Choices []struct {
                        Message struct {
                                Content string `json:"content"`
                        } `json:"message"`
                } `json:"choices"`
                Usage struct {
                        PromptTokens     int `json:"prompt_tokens"`
                        CompletionTokens int `json:"completion_tokens"`
                        TotalTokens      int `json:"total_tokens"`
                } `json:"usage"`
        }
        if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
                t.Fatalf("invalid JSON: %v", err)
        }
        if len(body.Choices) == 0 || body.Choices[0].Message.Content == "" {
                t.Fatalf("missing completion content: %s", rec.Body.String())
        }
        if body.Usage.CompletionTokens == 0 || body.Usage.PromptTokens == 0 {
                t.Fatalf("missing usage: %+v", body.Usage)
        }
}

func TestChatStreamingEmitsUsageAndDone(t *testing.T) {
        s := newTestServer(t)

        rec := httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", chatBody("Explain load shedding.", 12, true, true))
        s.Handler().ServeHTTP(rec, req)

        if rec.Code != http.StatusOK {
                t.Fatalf("status = %d, want 200", rec.Code)
        }
        if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
                t.Fatalf("content-type = %q, want text/event-stream", ct)
        }

        body := rec.Body.String()
        for _, want := range []string{
                "\"delta\":{\"role\":\"assistant\"}",
                "\"delta\":{\"content\":",
                "\"finish_reason\":\"stop\"",
                "\"usage\":{",
                "\"prompt_tokens\":",
                "\"total_tokens\":",
                "data: [DONE]",
        } {
                if !strings.Contains(body, want) {
                        t.Errorf("stream missing %q\nstream: %s", want, body)
                }
        }
}

func TestChatStreamingWithoutUsageRequestOmitsUsageChunk(t *testing.T) {
        s := newTestServer(t)

        rec := httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", chatBody("Explain budgets.", 8, true, false))
        s.Handler().ServeHTTP(rec, req)

        if strings.Contains(rec.Body.String(), "\"usage\":") {
                t.Fatal("usage chunk must only appear when include_usage was requested")
        }
        if !strings.Contains(rec.Body.String(), "data: [DONE]") {
                t.Fatal("stream must terminate with [DONE]")
        }
}

func TestChatRejectsEmptyPrompt(t *testing.T) {
        s := newTestServer(t)

        rec := httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
                strings.NewReader(`{"model":"test-mock","messages":[]}`))
        s.Handler().ServeHTTP(rec, req)

        if rec.Code != http.StatusBadRequest {
                t.Fatalf("status = %d, want 400", rec.Code)
        }
}

func TestMaxTokensCapsOutput(t *testing.T) {
        s := newTestServer(t)

        rec := httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", chatBody("Explain load shedding.", 4, false, false))
        s.Handler().ServeHTTP(rec, req)

        var body struct {
                Choices []struct {
                        Message struct {
                                Content string `json:"content"`
                        } `json:"message"`
                } `json:"choices"`
        }
        if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
                t.Fatalf("invalid JSON: %v", err)
        }
        words := strings.Fields(body.Choices[0].Message.Content)
        if len(words) != 4 {
                t.Fatalf("completion words = %d, want the requested 4 tokens", len(words))
        }
}

func TestModelsAndHealth(t *testing.T) {
        s := newTestServer(t)
        h := s.Handler()

        rec := httptest.NewRecorder()
        h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
        if !strings.Contains(rec.Body.String(), "test-mock") {
                t.Fatalf("models body = %s", rec.Body.String())
        }

        rec = httptest.NewRecorder()
        h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
        if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "ok") {
                t.Fatalf("health = %d %s", rec.Code, rec.Body.String())
        }
}

func TestMetricsExposeVLLMNames(t *testing.T) {
        s := newTestServer(t)

        // One completed request feeds the TTFT histogram.
        rec := httptest.NewRecorder()
        s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", chatBody("hi", 4, false, false)))

        rec = httptest.NewRecorder()
        s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
        out := rec.Body.String()

        for _, want := range []string{
                "vllm:num_requests_running 0",
                "vllm:num_requests_waiting 0",
                "vllm:kv_cache_usage_perc",
                "vllm:time_to_first_token_seconds_bucket{le=\"+Inf\"} 1",
                "vllm:time_to_first_token_seconds_count 1",
        } {
                if !strings.Contains(out, want) {
                        t.Errorf("metrics missing %q\n%s", want, out)
                }
        }
}

func TestSaturationSignalsGrowUnderLoad(t *testing.T) {
        // A server that processes slowly: several concurrent requests must show
        // running pinned at the slot count, a waiting queue and a full KV cache.
        s := New(Config{
                TTFT:                  20 * time.Millisecond,
                TokenDelay:            15 * time.Millisecond,
                SaturationConcurrency: 2,
                MaxTokens:             64,
        }, nil)

        const flood = 6
        var wg sync.WaitGroup
        start := make(chan struct{})
        for i := 0; i < flood; i++ {
                wg.Add(1)
                go func() {
                        defer wg.Done()
                        <-start
                        rec := httptest.NewRecorder()
                        req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", chatBody("hi", 32, true, false))
                        s.Handler().ServeHTTP(rec, req)
                }()
        }
        close(start)

        // Sample the gauges while the flood is in flight.
        time.Sleep(10 * time.Millisecond)
        rec := httptest.NewRecorder()
        s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
        out := rec.Body.String()

        if !strings.Contains(out, "vllm:num_requests_running 2") {
                t.Errorf("running should pin at the slot count:\n%s", out)
        }
        if !strings.Contains(out, "vllm:num_requests_waiting 4") {
                t.Errorf("the excess flood should wait in the queue:\n%s", out)
        }
        if kv := s.kvCacheUsage(); kv < 0.9 {
                t.Errorf("kv cache = %v, want saturated", kv)
        }

        wg.Wait()

        // After the flood drains the server reports idle gauges again.
        rec = httptest.NewRecorder()
        s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
        if !strings.Contains(rec.Body.String(), "vllm:num_requests_running 0") {
                t.Errorf("running should return to zero:\n%s", rec.Body.String())
        }
}

func TestClientDisconnectWhileQueuedIsDropped(t *testing.T) {
        s := New(Config{
                TTFT:                  time.Millisecond,
                TokenDelay:            time.Millisecond,
                SaturationConcurrency: 1,
        }, nil)

        // Occupy the only slot with a slow stream.
        block := make(chan struct{})
        slowCtx, cancel := context.WithCancel(context.Background())
        go func() {
                defer close(block)
                req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", chatBody("slow", 64, true, false))
                req = req.WithContext(slowCtx)
                s.Handler().ServeHTTP(httptest.NewRecorder(), req)
        }()
        time.Sleep(5 * time.Millisecond)

        // A queued request whose client disappears must not touch gauges.
        queuedCtx, queuedCancel := context.WithCancel(context.Background())
        go func() {
                req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", chatBody("queued", 8, true, false))
                req = req.WithContext(queuedCtx)
                time.Sleep(2 * time.Millisecond)
                queuedCancel()
                s.Handler().ServeHTTP(httptest.NewRecorder(), req)
        }()
        time.Sleep(5 * time.Millisecond)
        queuedCancel()

        cancel()
        <-block

        if waiting := s.waiting.Load(); waiting != 0 {
                t.Fatalf("waiting = %d, want 0 after disconnect", waiting)
        }
        if running := s.running.Load(); running != 0 {
                t.Fatalf("running = %d, want 0 after shutdown", running)
        }
}
