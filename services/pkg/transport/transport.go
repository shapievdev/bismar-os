// Package transport wires ConnectRPC onto net/http for every service.
//
// One place decides which wire protocols are enabled, how large a message may
// be and which interceptors run, so the services themselves only register
// handlers. Enabling gRPC, gRPC-Web and Connect (HTTP/JSON) on the same mux is
// what lets the browser, grpcurl and plain `curl -d '{...}'` all hit the same
// endpoint — see docs/adr/0006-connectrpc.md.
package transport

import (
	"context"
	"net/http"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/otelconnect"
)

// MaxMessageBytes bounds request and response size. A B2B order with a few
// hundred lines is tens of kilobytes; 4 MiB is generous and keeps a malformed
// or hostile request from allocating unbounded memory.
const MaxMessageBytes = 4 << 20

// NewServer builds a Connect server with the standard interceptor chain.
// Service-specific interceptors are appended after the telemetry one so that
// every span covers authorization work too.
func NewServer(extra ...connect.ServerInterceptor) (*connect.Server, error) {
	otelInterceptor, err := otelconnect.NewServerInterceptor(
		// Trust the incoming traceparent: the trace starts in the browser
		// (Next.js), so api-gateway must continue it rather than start a new one.
		otelconnect.WithTrustRemote(),
	)
	if err != nil {
		return nil, err
	}

	interceptors := make([]connect.ServerInterceptor, 0, len(extra)+1)
	interceptors = append(interceptors, otelInterceptor)
	interceptors = append(interceptors, extra...)

	return connect.NewServer(interceptors...), nil
}

// Mount attaches the Connect server to an HTTP mux with all three protocols.
func Mount(mux connecthttp.ServeMux, server *connect.Server) {
	connecthttp.Mount(mux, server,
		connecthttp.WithGRPC(),
		connecthttp.WithGRPCWeb(),
		connecthttp.WithProtoJSON(),
		connecthttp.WithReadMaxBytes(MaxMessageBytes),
		connecthttp.WithSendMaxBytes(MaxMessageBytes),
		// Compress only payloads where it pays off; a 200-byte response spends
		// more on gzip framing than it saves.
		connecthttp.WithCompressMinBytes(1024),
	)
}

// NewClient builds a Connect client for an internal service.
//
// gRPC is used between services (binary, HTTP/2, no base64 overhead) while the
// browser talks Connect/JSON to api-gateway. Same schemas, different framing.
func NewClient(baseURL string, extra ...connect.ClientInterceptor) (*connect.Client, error) {
	otelInterceptor, err := otelconnect.NewClientInterceptor()
	if err != nil {
		return nil, err
	}

	interceptors := make([]connect.ClientInterceptor, 0, len(extra)+1)
	interceptors = append(interceptors, otelInterceptor)
	interceptors = append(interceptors, extra...)

	transport := connecthttp.NewTransport(internalHTTPClient(), baseURL,
		connecthttp.WithGRPC(),
		connecthttp.WithReadMaxBytes(MaxMessageBytes),
		connecthttp.WithSendMaxBytes(MaxMessageBytes),
	)
	return connect.NewClient(transport, interceptors...), nil
}

// internalHTTPClient is tuned for service-to-service calls inside the cluster:
// no TLS (Istio provides mTLS at the transport layer in Kubernetes), HTTP/2
// without prior negotiation, and timeouts short enough that a stuck dependency
// surfaces as an error instead of a hanging request.
func internalHTTPClient() *http.Client {
	return &http.Client{
		Transport: h2cTransport,
		Timeout:   15 * time.Second,
	}
}

// CallContext opens a client call context so interceptors can set request
// headers. Callers that need to propagate the user identity must use it;
// without it PropagateInterceptor has nowhere to write.
func CallContext(ctx context.Context) (context.Context, *connect.CallInfo) {
	return connect.NewClientContext(ctx)
}
