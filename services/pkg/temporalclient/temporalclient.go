// Package temporalclient builds the Temporal client used by orders-svc, the
// workflow worker and ai-directors-svc.
//
// It exists so that tracing, the data converter and the namespace are
// configured identically everywhere: a workflow started by one service and
// signalled by another must agree on how payloads are encoded, or the signal
// silently fails to deserialize.
package temporalclient

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
)

// Options configures the client.
type Options struct {
	HostPort  string
	Namespace string
	Log       *slog.Logger
}

// Dial connects to Temporal with OpenTelemetry tracing enabled.
//
// The tracing interceptor is what makes the trace survive the asynchronous
// boundary: the span started by the HTTP request that created the order is
// linked to the spans of the activities that run minutes later.
func Dial(ctx context.Context, opts Options) (client.Client, error) {
	tracer, err := opentelemetry.NewTracer(opentelemetry.TracerOptions{
		Tracer: otel.Tracer("pro.bismar/aios/temporal"),
	})
	if err != nil {
		return nil, fmt.Errorf("temporal: build tracer: %w", err)
	}

	dialCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	c, err := client.DialContext(dialCtx, client.Options{
		HostPort:  opts.HostPort,
		Namespace: opts.Namespace,
		Logger:    newSlogAdapter(opts.Log),
		Interceptors: []interceptor.ClientInterceptor{
			interceptor.NewTracingInterceptor(tracer),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("temporal: dial %s (namespace %s): %w",
			opts.HostPort, opts.Namespace, err)
	}
	return c, nil
}

// Check is used as a readiness probe.
func Check(ctx context.Context, c client.Client) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	if _, err := c.CheckHealth(ctx, &client.CheckHealthRequest{}); err != nil {
		return fmt.Errorf("temporal: health check: %w", err)
	}
	return nil
}
