package sandbox

import (
	"sync"
	"time"
)

// RateLimiter is a small per-key fixed-window throttle used to protect the
// sandbox's own endpoints: minting is limited per origin, and the demo API
// is limited per session key. It is intentionally simpler than the
// gateway's per-tenant token bucket in internal/ratelimit — that one guards
// the inference path, this one just keeps the public demo polite.
type RateLimiter struct {
	mu        sync.Mutex
	perMinute int
	windows   map[string]*limiterWindow
	now       func() time.Time
}

type limiterWindow struct {
	bucket int64 // minute since the Unix epoch
	count  int
}

// NewRateLimiter allows n events per rolling minute for each key.
// n below one is raised to one so a limit can never reject everything.
func NewRateLimiter(n int) *RateLimiter {
	if n < 1 {
		n = 1
	}
	return &RateLimiter{
		perMinute: n,
		windows:   make(map[string]*limiterWindow),
		now:       time.Now,
	}
}

// Allow reports whether one more event is permitted for key right now.
func (l *RateLimiter) Allow(key string) bool {
	now := l.now()
	bucket := now.Unix() / 60

	l.mu.Lock()
	defer l.mu.Unlock()
	w, ok := l.windows[key]
	if !ok || w.bucket != bucket {
		// A fresh minute starts the key from scratch; a key that has not
		// been seen for a while must not accumulate debt.
		w = &limiterWindow{bucket: bucket}
		l.windows[key] = w
		if len(l.windows) > maxTrackedKeys {
			l.pruneLocked(bucket)
		}
	}
	if w.count >= l.perMinute {
		return false
	}
	w.count++
	return true
}

// maxTrackedKeys bounds the map so unauthenticated scanners cannot grow it
// without bound; entries far outside the current minute are dropped first.
const maxTrackedKeys = 10_000

// pruneLocked drops windows outside the current minute, then — if the map is
// still oversized — the oldest quarter of the remaining keys. Stale keys
// restart with a full budget on their next request, which is the safe
// direction for a demo-grade throttle.
func (l *RateLimiter) pruneLocked(current int64) {
	for key, w := range l.windows {
		if w.bucket < current {
			delete(l.windows, key)
		}
	}
	for key := range l.windows {
		if len(l.windows) <= maxTrackedKeys*3/4 {
			return
		}
		delete(l.windows, key)
	}
}
