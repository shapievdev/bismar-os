package internal

import (
	"log/slog"
	"net/http"
	"slices"
	"strings"
)

// CORS allows the browser at the configured origins to call the gateway.
//
// Only the listed origins are allowed, and credentials are permitted, because
// the browser sends the Keycloak access token in the Authorization header.
// A wildcard origin with credentials is rejected by browsers anyway, so being
// explicit here is both correct and necessary.
func CORS(allowedOrigins []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" && slices.Contains(allowedOrigins, origin) {
			h := w.Header()
			h.Set("Access-Control-Allow-Origin", origin)
			h.Set("Access-Control-Allow-Credentials", "true")
			h.Set("Vary", "Origin")
			// Connect and gRPC-Web need these beyond the simple-request set.
			h.Set("Access-Control-Allow-Headers", strings.Join([]string{
				"Content-Type", "Authorization", "Connect-Protocol-Version",
				"Connect-Timeout-Ms", "X-Grpc-Web", "X-User-Agent",
				"Grpc-Timeout", "traceparent", "tracestate",
			}, ", "))
			h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			h.Set("Access-Control-Expose-Headers", strings.Join([]string{
				"Grpc-Status", "Grpc-Message", "Grpc-Status-Details-Bin",
			}, ", "))
			h.Set("Access-Control-Max-Age", "7200")
		}

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// DebugBoomHandler raises a synthetic error so that smoke-core can assert the
// whole error path works: Sentry SDK -> GlitchTip, and a span marked as failed
// in Tempo.
//
// It is mounted only when BISMAR_ENV=local. An endpoint that panics on demand
// has no business existing in production.
func DebugBoomHandler(log *slog.Logger, capture func(r *http.Request) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		err := capture(r)
		log.ErrorContext(r.Context(), "synthetic error raised via /debug/boom",
			slog.Any("error", err))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"status":"error raised","hint":"check GlitchTip at http://localhost:8800"}`))
	}
}
