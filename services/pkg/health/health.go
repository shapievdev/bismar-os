// Package health implements liveness and readiness endpoints.
//
// The distinction matters in Kubernetes: a failing liveness probe restarts the
// pod, a failing readiness probe only removes it from the service. A service
// that cannot reach Citus is not broken — it should stop receiving traffic, not
// be killed in a loop. So dependency checks belong to readiness only.
package health

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// Check reports whether a dependency is usable.
type Check func(ctx context.Context) error

// Registry holds the readiness checks of one service.
type Registry struct {
	mu     sync.RWMutex
	checks map[string]Check
	// timeout bounds every individual check so one hung dependency cannot
	// make the whole probe time out.
	timeout time.Duration
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{checks: make(map[string]Check), timeout: 2 * time.Second}
}

// Register adds a readiness check.
func (r *Registry) Register(name string, c Check) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks[name] = c
}

type result struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

// LivenessHandler always reports OK: reaching it means the process is running
// and the HTTP server accepts connections.
func (r *Registry) LivenessHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, result{Status: "ok"})
	}
}

// ReadinessHandler runs every registered check in parallel.
func (r *Registry) ReadinessHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		r.mu.RLock()
		checks := make(map[string]Check, len(r.checks))
		for name, c := range r.checks {
			checks[name] = c
		}
		timeout := r.timeout
		r.mu.RUnlock()

		type outcome struct {
			name string
			err  error
		}
		out := make(chan outcome, len(checks))
		var wg sync.WaitGroup
		for name, c := range checks {
			wg.Add(1)
			go func(name string, c Check) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(req.Context(), timeout)
				defer cancel()
				out <- outcome{name: name, err: c(ctx)}
			}(name, c)
		}
		wg.Wait()
		close(out)

		res := result{Status: "ok", Checks: make(map[string]string, len(checks))}
		code := http.StatusOK
		for o := range out {
			if o.err != nil {
				res.Checks[o.name] = o.err.Error()
				res.Status = "unready"
				code = http.StatusServiceUnavailable
				continue
			}
			res.Checks[o.name] = "ok"
		}
		writeJSON(w, code, res)
	}
}

// Mount registers /healthz and /readyz on the given mux.
func (r *Registry) Mount(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", r.LivenessHandler())
	mux.HandleFunc("GET /readyz", r.ReadinessHandler())
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
