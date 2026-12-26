package sandbox

import (
	"context"
	"crypto/subtle"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/nynrathod/inference-guard/internal/apierror"
)

// HeaderKey carries the sandbox key on every request. The demo UI and any
// copied curl command must send it; the key is distinct from the
// Authorization header, which keeps its OpenAI-compatible meaning (the
// tenant API key) even where the gate is active.
const HeaderKey = "X-Sandbox-Key"

// HeaderInternal authenticates in-process callers (the traffic generator)
// that must not depend on a browser session. The value is generated at
// startup and never leaves the process.
const HeaderInternal = "X-Internal-Token"

// HeaderPin optionally carries the deployment-wide PIN that can additionally
// protect key minting (X-Sandbox-Pin on the mint request).
const HeaderPin = "X-Sandbox-Pin"

// Sandbox error codes surfaced to clients; the demo UI maps each of them to
// a friendly state instead of a raw 401.
const (
	CodeMissing    = "sandbox_key_missing"
	CodeExpired    = "sandbox_key_expired"
	CodePinNeeded  = "sandbox_pin_required"
	CodePinInvalid = "sandbox_pin_invalid"
)

type gateCtxKey struct{}

type gateInfo struct {
	Token     string
	Remaining time.Duration
}

// Gate guards handlers behind a live sandbox key. The in-process internal
// token is accepted as an equivalent credential so the traffic generator can
// drive the real request path without minting browser sessions.
type Gate struct {
	store         *Store
	internalToken string
	pin           string
}

// NewGate returns a Gate backed by store. internalToken and pin may be empty
// to disable the respective path.
func NewGate(store *Store, internalToken, pin string) *Gate {
	return &Gate{store: store, internalToken: internalToken, pin: pin}
}

// Middleware passes requests carrying a live sandbox key (or the internal
// token) through and rejects everything else with 401. Missing and expired
// keys are reported with distinct codes so clients can re-mint silently.
func (g *Gate) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token := r.Header.Get(HeaderKey); token != "" {
			if _, remaining, ok := g.store.Lookup(token); ok {
				ctx := context.WithValue(r.Context(), gateCtxKey{}, gateInfo{
					Token:     token,
					Remaining: remaining,
				})
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}
			// A token that is present but not live: expired or bogus. Both
			// mean "mint a new one", so the client treats them the same.
			apierror.Write(w, http.StatusUnauthorized, "sandbox_error", CodeExpired,
				"sandbox key expired, mint a new one")
			return
		}
		if g.internalToken != "" {
			given := r.Header.Get(HeaderInternal)
			if subtle.ConstantTimeCompare([]byte(given), []byte(g.internalToken)) == 1 {
				next.ServeHTTP(w, r)
				return
			}
		}
		apierror.Write(w, http.StatusUnauthorized, "sandbox_error", CodeMissing,
			"a valid X-Sandbox-Key header is required, mint one first")
	})
}

// CheckPin validates the optional deployment-wide PIN that can additionally
// protect key minting. An empty configured PIN disables the check.
func (g *Gate) CheckPin(r *http.Request) bool {
	if g.pin == "" {
		return true
	}
	given := r.Header.Get(HeaderPin)
	return subtle.ConstantTimeCompare([]byte(given), []byte(g.pin)) == 1
}

// HasPin reports whether minting is PIN-protected.
func (g *Gate) HasPin() bool { return g.pin != "" }

// TokenFromContext returns the sandbox key the request authenticated with.
func TokenFromContext(ctx context.Context) (string, bool) {
	info, ok := ctx.Value(gateCtxKey{}).(gateInfo)
	if !ok {
		return "", false
	}
	return info.Token, true
}

// ClientIP resolves the throttling identity of a request: the first hop in
// X-Forwarded-For when a load balancer set it (Cloud Run always does), the
// socket address otherwise.
func ClientIP(r *http.Request) string {
	if fwd := r.Header.Get("X-Forwarded-For"); fwd != "" {
		if ip, _, err := net.SplitHostPort(strings.TrimSpace(fwd)); err == nil {
			return ip
		}
		if ip, _, ok := strings.Cut(fwd, ","); ok {
			return strings.TrimSpace(ip)
		}
		return strings.TrimSpace(fwd)
	}
	if ip, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return ip
	}
	return r.RemoteAddr
}
