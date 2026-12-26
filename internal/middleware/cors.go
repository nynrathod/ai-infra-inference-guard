package middleware

import (
	"net/http"
	"strings"
)

// CORS headers used by the demo API and the browser-facing inference
// endpoints. X-Sandbox-Key carries the ephemeral demo credential;
// X-Request-ID and Retry-After are echoed to clients for tracing and
// back-off.
const (
	allowMethods  = "GET, POST, OPTIONS"
	allowHeaders  = "Authorization, Content-Type, X-Sandbox-Key, X-Sandbox-Pin, X-Request-ID"
	exposeHeaders = "X-Request-ID, Retry-After"
	maxAge        = "86400"
)

// CORS returns middleware that answers cross-origin requests from the
// configured origins. A "*" entry allows every origin — acceptable for the
// sandbox because access control is enforced by the ephemeral sandbox key,
// not by origin, and no cookies are ever involved. Preflight OPTIONS
// requests are answered directly; every other response carries the
// Access-Control headers so errors stay readable in the browser.
func CORS(allowedOrigins []string) func(http.Handler) http.Handler {
	allowAll := contains(allowedOrigins, "*")
	allowed := make(map[string]bool, len(allowedOrigins))
	for _, o := range allowedOrigins {
		if o = strings.TrimSpace(o); o != "" && o != "*" {
			allowed[strings.TrimSuffix(o, "/")] = true
		}
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if origin == "" {
				// Same-origin or non-browser request: nothing to add.
				next.ServeHTTP(w, r)
				return
			}

			switch {
			case allowAll:
				w.Header().Set("Access-Control-Allow-Origin", "*")
			case allowed[strings.TrimSuffix(origin, "/")]:
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Add("Vary", "Origin")
			default:
				// An origin we do not trust: no CORS headers, so the
				// browser blocks the response. The request still reaches
				// the backend and is evaluated by the sandbox gate.
				w.Header().Add("Vary", "Origin")
			}

			// Preflight: describe the API surface and stop here.
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				w.Header().Set("Access-Control-Allow-Methods", allowMethods)
				w.Header().Set("Access-Control-Allow-Headers", allowHeaders)
				w.Header().Set("Access-Control-Max-Age", maxAge)
				w.WriteHeader(http.StatusNoContent)
				return
			}

			w.Header().Set("Access-Control-Expose-Headers", exposeHeaders)
			next.ServeHTTP(w, r)
		})
	}
}

func contains(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}
