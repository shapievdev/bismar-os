// Package sentry initialises the Sentry SDK for error reporting.
//
// The local backend is GlitchTip (Sentry-compatible), see
// docs/adr/0008-glitchtip-instead-of-sentry.md. Because GlitchTip's DSN only
// exists after `make seed-glitchtip`, an empty SENTRY_DSN must be a no-op rather
// than a startup failure: a reference environment that refuses to boot without
// an error tracker is worse than one that reports errors only to the log.
package sentry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel/trace"
)

// Options configures the SDK.
type Options struct {
	DSN         string
	ServiceName string
	Env         string
	Release     string
}

// Client wraps the SDK so callers do not need to know whether it is enabled.
type Client struct {
	enabled bool
	log     *slog.Logger
}

// Init starts the SDK. With an empty DSN it returns a disabled client and logs
// that errors will only go to the log.
func Init(opts Options, log *slog.Logger) (*Client, error) {
	if opts.DSN == "" {
		log.Info("sentry disabled: SENTRY_DSN is empty, errors go to the log only",
			slog.String("hint", "run `make seed-glitchtip` to create a project and get a DSN"))
		return &Client{enabled: false, log: log}, nil
	}

	err := sentry.Init(sentry.ClientOptions{
		Dsn:              opts.DSN,
		Environment:      opts.Env,
		Release:          opts.Release,
		ServerName:       opts.ServiceName,
		AttachStacktrace: true,
		// Performance data goes to Tempo via OpenTelemetry, not to the error
		// tracker: GlitchTip has no performance UI anyway.
		EnableTracing: false,
		BeforeSend: func(event *sentry.Event, _ *sentry.EventHint) *sentry.Event {
			event.Tags["service_name"] = opts.ServiceName
			return event
		},
	})
	if err != nil {
		return nil, fmt.Errorf("sentry: init: %w", err)
	}
	log.Info("sentry enabled", slog.String("environment", opts.Env))
	return &Client{enabled: true, log: log}, nil
}

// CaptureError reports an error, attaching the trace ID so the entry in GlitchTip
// can be matched with the trace in Tempo.
func (c *Client) CaptureError(ctx context.Context, err error, tags map[string]string) {
	if err == nil {
		return
	}
	if !c.enabled {
		c.log.ErrorContext(ctx, "error", slog.Any("error", err))
		return
	}
	hub := sentry.CurrentHub().Clone()
	hub.ConfigureScope(func(scope *sentry.Scope) {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			scope.SetTag("trace_id", sc.TraceID().String())
			scope.SetTag("span_id", sc.SpanID().String())
		}
		for k, v := range tags {
			scope.SetTag(k, v)
		}
	})
	hub.CaptureException(err)
}

// Recover reports a panic and re-panics so the caller's own recovery logic,
// if any, still runs.
func (c *Client) Recover(ctx context.Context) {
	r := recover()
	if r == nil {
		return
	}
	err, ok := r.(error)
	if !ok {
		err = fmt.Errorf("panic: %v", r)
	}
	c.CaptureError(ctx, err, map[string]string{"kind": "panic"})
	c.Flush(2 * time.Second)
	panic(r)
}

// Flush waits for queued events to be delivered.
func (c *Client) Flush(timeout time.Duration) {
	if !c.enabled {
		return
	}
	if !sentry.Flush(timeout) {
		c.log.Warn("sentry: flush timed out, some events were dropped")
	}
}

// ErrTest is the error raised by the /debug/boom endpoint in local mode. It
// exists so smoke-core can assert that an error really reached GlitchTip.
var ErrTest = errors.New("bismar: synthetic test error from /debug/boom")
