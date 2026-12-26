// Package sandbox provides the ephemeral access keys that keep the public
// demo deployment closed: no accounts and no persistent storage — a key is
// minted on demand, lives in memory for a short time-to-live, is swept by a
// janitor once it expires, and the whole store is wiped when the process
// restarts (which on Cloud Run happens on every scale to zero).
package sandbox

import (
        "context"
        "crypto/rand"
        "encoding/base64"
        "errors"
        "sync"
        "time"
)

// Errors reported by Mint; callers map them to distinct HTTP responses so the
// client can tell a throttled mint from a full store apart.
var (
        // ErrThrottled is returned when the calling origin has minted more keys
        // than the configured per-minute budget allows.
        ErrThrottled = errors.New("origin has minted too many sandbox keys, retry later")
        // ErrFull is returned when the store already holds the configured
        // maximum number of live keys.
        ErrFull = errors.New("sandbox is at capacity, retry later")
)

// Session is one live sandbox key. Token is the secret handed to the client;
// ExpiresAt lets the client show an honest countdown instead of learning
// about expiry from a 401.
type Session struct {
        Token     string    `json:"token"`
        CreatedAt time.Time `json:"created_at"`
        ExpiresAt time.Time `json:"expires_at"`
}

// TTL returns the remaining lifetime of the session.
func (s Session) TTL() time.Duration { return time.Until(s.ExpiresAt) }

// storeEntry is the internal record behind a Session.
type storeEntry struct {
        session Session
        origin  string
}

// Store mints and validates sandbox keys in memory.
type Store struct {
        mu       sync.Mutex
        ttl      time.Duration
        maxLive  int
        sessions map[string]*storeEntry

        mintLimiter *RateLimiter

        // now is swapped in tests for deterministic expiry.
        now func() time.Time
}

// NewStore returns a Store whose keys live for ttl, hold at most maxLive
// concurrent entries, and allow at most mintsPerMinute per origin.
func NewStore(ttl time.Duration, maxLive, mintsPerMinute int) *Store {
        if ttl <= 0 {
                ttl = 30 * time.Minute
        }
        if maxLive < 1 {
                maxLive = 1
        }
        if mintsPerMinute < 1 {
                mintsPerMinute = 1
        }
        return &Store{
                ttl:         ttl,
                maxLive:     maxLive,
                sessions:    make(map[string]*storeEntry),
                mintLimiter: NewRateLimiter(mintsPerMinute),
                now:         time.Now,
        }
}

// Mint creates a new key for the given origin, subject to the per-origin
// mint throttle and the live-key capacity. Expired entries are evicted
// before the capacity check, so stale keys never block new visitors.
func (s *Store) Mint(origin string) (Session, error) {
        if !s.mintLimiter.Allow("mint:" + origin) {
                return Session{}, ErrThrottled
        }

        s.mu.Lock()
        defer s.mu.Unlock()
        s.sweepLocked()

        if len(s.sessions) >= s.maxLive {
                return Session{}, ErrFull
        }

        token, err := newToken()
        if err != nil {
                return Session{}, err
        }
        now := s.now()
        entry := &storeEntry{
                session: Session{
                        Token:     token,
                        CreatedAt: now,
                        ExpiresAt: now.Add(s.ttl),
                },
                origin: origin,
        }
        s.sessions[token] = entry
        return entry.session, nil
}

// Lookup reports the live session for a token and its remaining lifetime.
// Expired tokens are removed as a side effect.
func (s *Store) Lookup(token string) (Session, time.Duration, bool) {
        s.mu.Lock()
        defer s.mu.Unlock()
        entry, ok := s.sessions[token]
        if !ok {
                return Session{}, 0, false
        }
        if s.now().After(entry.session.ExpiresAt) {
                delete(s.sessions, token)
                return Session{}, 0, false
        }
        return entry.session, time.Until(entry.session.ExpiresAt), true
}

// Active reports the number of live keys, for diagnostics and tests.
func (s *Store) Active() int {
        s.mu.Lock()
        defer s.mu.Unlock()
        s.sweepLocked()
        return len(s.sessions)
}

// Run periodically wipes expired keys until the context is cancelled. The
// sweep also happens lazily on Mint and Lookup, so the janitor is a
// best-effort memory hygiene loop, not a correctness requirement.
func (s *Store) Run(ctx context.Context) {
        interval := s.ttl / 10
        if interval < 100*time.Millisecond {
                interval = 100 * time.Millisecond
        }
        ticker := time.NewTicker(interval)
        defer ticker.Stop()
        for {
                select {
                case <-ctx.Done():
                        return
                case <-ticker.C:
                        s.mu.Lock()
                        s.sweepLocked()
                        s.mu.Unlock()
                }
        }
}

// sweepLocked drops every expired entry. Caller must hold s.mu.
func (s *Store) sweepLocked() {
        now := s.now()
        for token, entry := range s.sessions {
                if now.After(entry.session.ExpiresAt) {
                        delete(s.sessions, token)
                }
        }
}

// newToken returns 32 bytes of entropy in URL-safe base64: enough that keys
// cannot be guessed, short enough to paste into a curl command.
func newToken() (string, error) {
        buf := make([]byte, 32)
        if _, err := rand.Read(buf); err != nil {
                return "", err
        }
        return base64.RawURLEncoding.EncodeToString(buf), nil
}
