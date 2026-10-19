// Package server starts the HTTP server that every service exposes.
//
// One port serves everything: ConnectRPC (gRPC, gRPC-Web and HTTP/JSON on the
// same handler), health probes and, in local mode, the /debug/boom endpoint.
// h2c is required because gRPC needs HTTP/2 and there is no TLS inside the
// docker network — in Kubernetes Istio provides mTLS at the transport layer.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"

	"pro.bismar/aios/services/pkg/health"
)

// Server owns the listener and the shutdown sequence.
type Server struct {
	mux             *http.ServeMux
	httpSrv         *http.Server
	log             *slog.Logger
	shutdownTimeout time.Duration
	onShutdown      []func(context.Context) error
}

// Options configures the server.
type Options struct {
	Addr            string
	Log             *slog.Logger
	Health          *health.Registry
	ShutdownTimeout time.Duration
	// Middleware wraps the whole mux. Used by api-gateway for CORS; health
	// probes go through it too, which is intentional — a probe that bypasses
	// middleware can report healthy while real traffic fails.
	Middleware func(http.Handler) http.Handler
}

// New builds the server and mounts health endpoints.
func New(opts Options) *Server {
	mux := http.NewServeMux()
	if opts.Health != nil {
		opts.Health.Mount(mux)
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = 15 * time.Second
	}

	var handler http.Handler = mux
	if opts.Middleware != nil {
		handler = opts.Middleware(handler)
	}

	return &Server{
		mux: mux,
		httpSrv: &http.Server{
			Addr:    opts.Addr,
			Handler: h2c.NewHandler(handler, &http2.Server{}),
			// Long read timeouts would break server-streaming RPCs; the write
			// timeout is left open for the same reason. Idle connections are
			// still reaped.
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       120 * time.Second,
		},
		log:             opts.Log,
		shutdownTimeout: opts.ShutdownTimeout,
	}
}

// Mux exposes the router so pkg/transport can mount the Connect server on it.
func (s *Server) Mux() *http.ServeMux { return s.mux }

// Handle mounts a plain HTTP handler, e.g. /metrics or /debug/boom.
func (s *Server) Handle(pattern string, handler http.Handler) {
	s.mux.Handle(pattern, handler)
}

// HandleFunc mounts a plain HTTP handler.
func (s *Server) HandleFunc(pattern string, handler http.HandlerFunc) {
	s.mux.HandleFunc(pattern, handler)
}

// OnShutdown registers a cleanup function, run in reverse order of registration.
func (s *Server) OnShutdown(fn func(context.Context) error) {
	s.onShutdown = append(s.onShutdown, fn)
}

// Run serves until SIGINT/SIGTERM, then shuts down gracefully.
func (s *Server) Run(ctx context.Context) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", s.httpSrv.Addr)
	if err != nil {
		return fmt.Errorf("server: listen on %s: %w", s.httpSrv.Addr, err)
	}

	errCh := make(chan error, 1)
	go func() {
		s.log.Info("server listening", slog.String("addr", s.httpSrv.Addr))
		if err := s.httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("server: serve: %w", err)
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		s.log.Info("shutdown signal received, draining connections")
	}

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.shutdownTimeout)
	defer cancel()

	var errs []error
	if err := s.httpSrv.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("server: shutdown: %w", err))
	}
	for i := len(s.onShutdown) - 1; i >= 0; i-- {
		if err := s.onShutdown[i](shutdownCtx); err != nil {
			errs = append(errs, err)
		}
	}
	s.log.Info("shutdown complete")
	return errors.Join(errs...)
}
