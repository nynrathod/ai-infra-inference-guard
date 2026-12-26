package sandbox

import (
        "context"
        "errors"
        "net/http"
        "net/http/httptest"
        "strings"
        "sync"
        "testing"
        "time"
)

func TestStoreMintAndLookup(t *testing.T) {
        s := NewStore(time.Minute, 10, 10)

        sess, err := s.Mint("203.0.113.1")
        if err != nil {
                t.Fatalf("mint: %v", err)
        }
        if sess.Token == "" {
                t.Fatal("mint returned an empty token")
        }
        if sess.TTL() <= 0 || sess.TTL() > time.Minute {
                t.Fatalf("ttl = %v, want within (0, 1m]", sess.TTL())
        }

        got, remaining, ok := s.Lookup(sess.Token)
        if !ok {
                t.Fatal("lookup rejected a live token")
        }
        if got.Token != sess.Token {
                t.Fatalf("lookup token = %q, want %q", got.Token, sess.Token)
        }
        if remaining <= 0 {
                t.Fatalf("remaining = %v, want > 0", remaining)
        }
        if s.Active() != 1 {
                t.Fatalf("active = %d, want 1", s.Active())
        }
}

func TestStoreLookupUnknownAndExpired(t *testing.T) {
        s := NewStore(time.Minute, 10, 10)

        if _, _, ok := s.Lookup("nope"); ok {
                t.Fatal("lookup accepted an unknown token")
        }

        now := time.Now()
        s.now = func() time.Time { return now }
        sess, _ := s.Mint("203.0.113.2")
        s.now = func() time.Time { return now.Add(2 * time.Minute) }

        if _, _, ok := s.Lookup(sess.Token); ok {
                t.Fatal("lookup accepted an expired token")
        }
        if s.Active() != 0 {
                t.Fatalf("active after expiry = %d, want 0", s.Active())
        }
}

func TestStoreRespectsCapacityAndEvictsExpired(t *testing.T) {
        s := NewStore(time.Minute, 2, 10)

        if _, err := s.Mint("a"); err != nil {
                t.Fatalf("mint a: %v", err)
        }
        if _, err := s.Mint("b"); err != nil {
                t.Fatalf("mint b: %v", err)
        }
        if _, err := s.Mint("c"); !errors.Is(err, ErrFull) {
                t.Fatalf("mint at capacity = %v, want ErrFull", err)
        }

        // Expired keys must free capacity even before the janitor runs.
        now := time.Now()
        s.now = func() time.Time { return now.Add(2 * time.Minute) }
        if _, err := s.Mint("c"); err != nil {
                t.Fatalf("mint after expiry should evict and succeed: %v", err)
        }
        if s.Active() != 1 {
                t.Fatalf("active = %d, want 1", s.Active())
        }
}

func TestStoreThrottlesPerOrigin(t *testing.T) {
        s := NewStore(time.Minute, 100, 2)

        if _, err := s.Mint("203.0.113.9"); err != nil {
                t.Fatalf("mint 1: %v", err)
        }
        if _, err := s.Mint("203.0.113.9"); err != nil {
                t.Fatalf("mint 2: %v", err)
        }
        if _, err := s.Mint("203.0.113.9"); !errors.Is(err, ErrThrottled) {
                t.Fatalf("mint 3 = %v, want ErrThrottled", err)
        }
        // Another origin has its own budget.
        if _, err := s.Mint("198.51.100.7"); err != nil {
                t.Fatalf("mint other origin: %v", err)
        }
}

func TestRateLimiterFixedWindow(t *testing.T) {
        l := NewRateLimiter(2)
        now := time.Now()
        l.now = func() time.Time { return now }

        if !l.Allow("k") || !l.Allow("k") {
                t.Fatal("first two events within budget should be allowed")
        }
        if l.Allow("k") {
                t.Fatal("third event in the same minute should be rejected")
        }
        if !l.Allow("other") {
                t.Fatal("a different key has an independent budget")
        }

        l.now = func() time.Time { return now.Add(61 * time.Second) }
        if !l.Allow("k") {
                t.Fatal("a new minute must reset the budget")
        }
}

func TestStoreJanitorWipesExpired(t *testing.T) {
        s := NewStore(150*time.Millisecond, 10, 10)

        ctx, cancel := context.WithCancel(context.Background())
        defer cancel()
        go s.Run(ctx)

        if _, err := s.Mint("a"); err != nil {
                t.Fatalf("mint: %v", err)
        }
        // Expiry (150ms) plus one janitor tick (15ms) lands well inside the wait.
        time.Sleep(400 * time.Millisecond)

        s.mu.Lock()
        count := len(s.sessions)
        s.mu.Unlock()
        if count != 0 {
                t.Fatalf("janitor left %d entries, want 0", count)
        }
}

func TestGateMiddleware(t *testing.T) {
        store := NewStore(time.Minute, 10, 10)
        gate := NewGate(store, "internal-secret", "1234")

        sess, err := store.Mint("203.0.113.1")
        if err != nil {
                t.Fatalf("mint: %v", err)
        }

        var okCalls int
        inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
                token, ok := TokenFromContext(r.Context())
                if !ok {
                        t.Error("sandbox-authenticated request lost its token in context")
                } else if token != sess.Token {
                        t.Errorf("inner handler saw token %q, want %q", token, sess.Token)
                }
                okCalls++
                w.WriteHeader(http.StatusOK)
        })

        h := gate.Middleware(inner)

        // Live key passes and carries the token in the context.
        rec := httptest.NewRecorder()
        req := httptest.NewRequest(http.MethodGet, "/", nil)
        req.Header.Set(HeaderKey, sess.Token)
        h.ServeHTTP(rec, req)
        if rec.Code != http.StatusOK {
                t.Fatalf("status = %d, want 200", rec.Code)
        }

        // Missing key.
        rec = httptest.NewRecorder()
        h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
        if rec.Code != http.StatusUnauthorized {
                t.Fatalf("missing key status = %d, want 401", rec.Code)
        }
        if got := rec.Header().Get("Content-Type"); got != "application/json" {
                t.Fatalf("content-type = %q", got)
        }
        if body := rec.Body.String(); !containsCode(body, CodeMissing) {
                t.Fatalf("body = %q, want code %q", body, CodeMissing)
        }

        // Expired key reports the expiry code.
        now := time.Now()
        store.now = func() time.Time { return now.Add(2 * time.Minute) }
        rec = httptest.NewRecorder()
        req = httptest.NewRequest(http.MethodGet, "/", nil)
        req.Header.Set(HeaderKey, sess.Token)
        h.ServeHTTP(rec, req)
        if rec.Code != http.StatusUnauthorized {
                t.Fatalf("expired key status = %d, want 401", rec.Code)
        }
        if body := rec.Body.String(); !containsCode(body, CodeExpired) {
                t.Fatalf("body = %q, want code %q", body, CodeExpired)
        }

        // Internal token passes without a sandbox key or a context entry.
        internal := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
                if _, ok := TokenFromContext(r.Context()); ok {
                        t.Error("internal-token request should not carry a sandbox context")
                }
                w.WriteHeader(http.StatusOK)
        })
        hInternal := gate.Middleware(internal)

        rec = httptest.NewRecorder()
        req = httptest.NewRequest(http.MethodGet, "/", nil)
        req.Header.Set(HeaderInternal, "internal-secret")
        hInternal.ServeHTTP(rec, req)
        if rec.Code != http.StatusOK {
                t.Fatalf("internal token status = %d, want 200", rec.Code)
        }

        // Wrong internal token is rejected.
        rec = httptest.NewRecorder()
        req = httptest.NewRequest(http.MethodGet, "/", nil)
        req.Header.Set(HeaderInternal, "wrong")
        hInternal.ServeHTTP(rec, req)
        if rec.Code != http.StatusUnauthorized {
                t.Fatalf("wrong internal token status = %d, want 401", rec.Code)
        }
        if okCalls != 1 {
                t.Fatalf("sandbox-authenticated calls = %d, want 1", okCalls)
        }
}

func TestGatePin(t *testing.T) {
        store := NewStore(time.Minute, 10, 10)
        gate := NewGate(store, "", "let-me-in")

        req := httptest.NewRequest(http.MethodPost, "/", nil)
        if gate.CheckPin(req) {
                t.Fatal("pin check passed without a pin header")
        }
        req.Header.Set(HeaderPin, "wrong")
        if gate.CheckPin(req) {
                t.Fatal("pin check passed with a wrong pin")
        }
        req.Header.Set(HeaderPin, "let-me-in")
        if !gate.CheckPin(req) {
                t.Fatal("pin check failed with the right pin")
        }

        if !NewGate(store, "", "").CheckPin(req) {
                t.Fatal("an unset pin must disable the check")
        }
}

func TestClientIP(t *testing.T) {
        req := httptest.NewRequest(http.MethodGet, "/", nil)
        req.RemoteAddr = "10.0.0.1:5555"
        if got := ClientIP(req); got != "10.0.0.1" {
                t.Fatalf("clientIP = %q, want 10.0.0.1", got)
        }

        req.Header.Set("X-Forwarded-For", "203.0.113.5, 10.0.0.2")
        if got := ClientIP(req); got != "203.0.113.5" {
                t.Fatalf("clientIP = %q, want 203.0.113.5", got)
        }
}

func TestStoreMintIsConcurrencySafe(t *testing.T) {
        s := NewStore(time.Minute, 50, 200)

        var wg sync.WaitGroup
        tokens := make(chan string, 50)
        for i := 0; i < 50; i++ {
                wg.Add(1)
                go func() {
                        defer wg.Done()
                        sess, err := s.Mint("203.0.113.1")
                        if err == nil {
                                tokens <- sess.Token
                        }
                }()
        }
        wg.Wait()
        close(tokens)

        seen := make(map[string]bool)
        for token := range tokens {
                if seen[token] {
                        t.Fatalf("duplicate token minted: %s", token)
                }
                seen[token] = true
        }
        if s.Active() != len(seen) {
                t.Fatalf("active = %d, want %d", s.Active(), len(seen))
        }
}

func containsCode(body, code string) bool {
        return strings.Contains(body, `"`+code+`"`)
}
