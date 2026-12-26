// Package mockvllm is an OpenAI-compatible model server with vLLM-shaped
// Prometheus metrics, used by the zero-GPU demo deployment: the gateway
// proxies to it exactly like it proxies to real vLLM, and the AIMD
// controller drives on its saturation signals. It deliberately saturates —
// requests above the configured concurrency queue up, the KV cache gauge
// climbs and time to first token grows — so adaptive admission control can
// be demonstrated end to end without burning GPU hours.
package mockvllm

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Config tunes the simulated model server.
type Config struct {
	// Addr is the listen address, default "127.0.0.1:8001".
	Addr string
	// Model is the model name reported by /v1/models and chat completions.
	Model string
	// TTFT is the base time to first token when the server is idle.
	TTFT time.Duration
	// TokenDelay is the pause between streamed content chunks.
	TokenDelay time.Duration
	// SaturationConcurrency is the number of requests the "GPU" can run at
	// once; requests beyond it queue and inflate every saturation signal.
	SaturationConcurrency int
	// MaxTokens caps the requested max_tokens so a single chat request can
	// not hold a slot for minutes.
	MaxTokens int
}

// defaults for unset Config fields.
const (
	defaultAddr     = "127.0.0.1:8001"
	defaultTTFT     = 300 * time.Millisecond
	defaultTokenGap = 35 * time.Millisecond
	defaultSatCap   = 8
	defaultMaxToks  = 512
)

// Server is the mock model server. It is safe for concurrent use.
type Server struct {
	cfg   Config
	log   *slog.Logger
	slots chan struct{} // bounded "GPU" execution slots

	running atomic.Int64
	waiting atomic.Int64

	ttftMu      sync.Mutex
	ttftBuckets []uint64
	ttftCount   uint64
	ttftSum     float64
}

// New returns a Server with the given configuration and sane defaults for
// anything left unset.
func New(cfg Config, log *slog.Logger) *Server {
	normalize(&cfg)
	if log == nil {
		log = slog.Default()
	}
	return &Server{
		cfg:         cfg,
		log:         log,
		slots:       make(chan struct{}, cfg.SaturationConcurrency),
		ttftBuckets: make([]uint64, len(ttftBucketBounds)),
	}
}

func normalize(c *Config) {
	if c.Addr == "" {
		c.Addr = defaultAddr
	}
	if c.Model == "" {
		c.Model = "inference-guard-mock-0.5b"
	}
	if c.TTFT <= 0 {
		c.TTFT = defaultTTFT
	}
	if c.TokenDelay <= 0 {
		c.TokenDelay = defaultTokenGap
	}
	if c.SaturationConcurrency < 1 {
		c.SaturationConcurrency = defaultSatCap
	}
	if c.MaxTokens < 1 {
		c.MaxTokens = defaultMaxToks
	}
}

// Run serves until the context is cancelled, then drains connections.
func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("mock model server listen %s: %w", s.cfg.Addr, err)
	}

	srv := &http.Server{Handler: s.Handler()} // no timeouts: streams are long-lived
	errCh := make(chan error, 1)
	go func() {
		s.log.Info("mock model server listening", "addr", s.cfg.Addr, "model", s.cfg.Model)
		if err := srv.Serve(listener); err != nil && err != http.ErrServerClosed {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("mock model server shutdown: %w", err)
		}
		return nil
	}
}

// Handler returns the HTTP handler; tests use it directly.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", s.chat)
	mux.HandleFunc("GET /v1/models", s.models)
	mux.HandleFunc("GET /health", s.health)
	mux.HandleFunc("GET /metrics", s.metrics)
	return mux
}

// chatRequest is the subset of the OpenAI wire format the server reads.
type chatRequest struct {
	Model    string `json:"model"`
	Messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
	MaxTokens     int64 `json:"max_tokens"`
	Stream        bool  `json:"stream"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

func (r chatRequest) lastUserPrompt() string {
	for i := len(r.Messages) - 1; i >= 0; i-- {
		if r.Messages[i].Role == "user" && r.Messages[i].Content != "" {
			return r.Messages[i].Content
		}
	}
	if len(r.Messages) > 0 {
		return r.Messages[len(r.Messages)-1].Content
	}
	return ""
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	var req chatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	prompt := req.lastUserPrompt()
	if prompt == "" {
		http.Error(w, "messages must contain a user prompt", http.StatusBadRequest)
		return
	}

	// Queue for a "GPU" slot: the wait becomes queue depth, waiting-queue
	// growth and — via the delayed first token — the latency signal.
	enqueue := time.Now()
	s.waiting.Add(1)
	select {
	case s.slots <- struct{}{}:
	case <-r.Context().Done():
		s.waiting.Add(-1)
		return // client went away while queued; nothing to answer
	}
	queueWait := time.Since(enqueue)
	s.waiting.Add(-1)
	s.running.Add(1)
	defer func() {
		s.running.Add(-1)
		<-s.slots
	}()

	ttft := s.cfg.TTFT + queueWait
	s.recordTTFT(ttft)

	content := answerFor(prompt)
	tokens := splitTokens(content, s.tokenCap(req.MaxTokens))
	promptTokens := len(prompt)/4 + 1
	completionTokens := len(tokens)

	if !req.Stream {
		s.writeCompletion(w, r, req, tokens, promptTokens, completionTokens)
		return
	}
	s.writeStream(w, r, req, tokens, promptTokens, completionTokens, ttft)
}

// tokenCap resolves the requested max_tokens against the server cap.
func (s *Server) tokenCap(requested int64) int {
	limit := int(requested)
	if limit < 1 {
		limit = 64
	}
	if limit > s.cfg.MaxTokens {
		limit = s.cfg.MaxTokens
	}
	return limit
}

func (s *Server) writeCompletion(w http.ResponseWriter, r *http.Request, req chatRequest, tokens []string, promptTokens, completionTokens int) {
	content := joinTokens(tokens)
	resp := map[string]any{
		"id":      "chatcmpl-mock",
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   s.cfg.Model,
		"choices": []any{map[string]any{
			"index": 0,
			"message": map[string]any{
				"role":    "assistant",
				"content": content,
			},
			"finish_reason": "stop",
		}},
		"usage": map[string]any{
			"prompt_tokens":     promptTokens,
			"completion_tokens": completionTokens,
			"total_tokens":      promptTokens + completionTokens,
		},
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) writeStream(w http.ResponseWriter, r *http.Request, req chatRequest, tokens []string, promptTokens, completionTokens int, ttft time.Duration) {
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)

	frame := func(payload any) bool {
		data, err := json.Marshal(payload)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return false
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}

	// Time to first token: the role chunk first, then a pause so both the
	// gateway and the browser measure a realistic TTFT.
	if !frame(chunk(s.cfg.Model, map[string]any{"role": "assistant"}, nil)) {
		return
	}
	if !s.sleep(r.Context(), ttft) {
		return
	}

	for _, tok := range tokens {
		if !frame(chunk(s.cfg.Model, map[string]any{"content": tok + " "}, nil)) {
			return
		}
		if !s.sleep(r.Context(), s.cfg.TokenDelay) {
			return
		}
	}

	// Terminal choice chunk, then the usage chunk (vLLM appends it when the
	// gateway requests stream_options.include_usage), then [DONE].
	if !frame(chunk(s.cfg.Model, map[string]any{}, "stop")) {
		return
	}
	if req.StreamOptions != nil && req.StreamOptions.IncludeUsage {
		if !frame(map[string]any{
			"id":      "chatcmpl-mock",
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   s.cfg.Model,
			"choices": []any{},
			"usage": map[string]any{
				"prompt_tokens":     promptTokens,
				"completion_tokens": completionTokens,
				"total_tokens":      promptTokens + completionTokens,
			},
		}) {
			return
		}
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

func chunk(model string, delta map[string]any, finish any) map[string]any {
	payload := map[string]any{
		"id":      "chatcmpl-mock",
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []any{map[string]any{
			"index":         0,
			"delta":         delta,
			"finish_reason": finish,
		}},
	}
	return payload
}

// sleep waits for d unless the request is cancelled first.
func (s *Server) sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *Server) models(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data": []any{map[string]any{
			"id":       s.cfg.Model,
			"object":   "model",
			"owned_by": "inference-guard",
		}},
	})
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"status":"ok"}`)
}

// kvCacheUsage models KV cache pressure: near-empty at rest, pinned close to
// full when every "GPU" slot is busy — the state that marks the model server
// saturated and makes the AIMD controller tighten tenant limits.
func (s *Server) kvCacheUsage() float64 {
	running := s.running.Load()
	frac := float64(running) / float64(s.cfg.SaturationConcurrency)
	if frac > 1 {
		frac = 1
	}
	const floor, ceiling = 0.05, 0.99
	return floor + (ceiling-floor)*frac
}

// answerFor deterministically maps a prompt to one of the canned answers so
// the demo shows stable, relevant text instead of random noise.
func answerFor(prompt string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(prompt))
	return answers[h.Sum32()%uint32(len(answers))]
}

// answers paraphrase the gateway's actual behaviour so the playground
// answers stay on-topic for every prompt the demo sends.
var answers = []string{
	"Load shedding rejects extra requests quickly so the accepted ones stay fast. The client waits for the time given in Retry-After, then tries again. The noisy tenant is cut hardest, so the light one still gets through.",
	"Admission control caps how many requests each tenant may run at once. When a tenant is over its concurrency limit the gateway answers with 429 and a Retry-After instead of letting the model queue grow and every latency collapse.",
	"An AIMD controller watches model server signals: waiting queue depth, KV cache pressure and the p95 time to first token. While the server is saturated, tenant limits shrink multiplicatively; once healthy for a few ticks they grow back additively.",
	"Token budgets reserve an estimate up front and settle to the usage the model reports. A tenant that burns its window gets 429 budget responses until the window rolls over, so one tenant can never spend another tenant's capacity.",
}

// splitTokens returns at most limit whitespace-separated words of content.
func splitTokens(content string, limit int) []string {
	words := fields(content)
	if len(words) > limit {
		words = words[:limit]
	}
	return words
}

func joinTokens(words []string) string {
	out := ""
	for _, w := range words {
		if out != "" {
			out += " "
		}
		out += w
	}
	return out
}

func fields(s string) []string {
	var out []string
	start := -1
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == ' ' || s[i] == '\n' || s[i] == '\t' {
			if start >= 0 {
				out = append(out, s[start:i])
				start = -1
			}
			continue
		}
		if start < 0 {
			start = i
		}
	}
	return out
}
