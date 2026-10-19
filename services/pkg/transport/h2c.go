package transport

import (
	"context"
	"crypto/tls"
	"net"
	"time"

	"golang.org/x/net/http2"
)

// h2cTransport speaks HTTP/2 over plaintext TCP (h2c).
//
// gRPC requires HTTP/2, and inside the docker network or the Kubernetes
// namespace there is no TLS to negotiate ALPN with: in compose the network is
// isolated, in Kubernetes Istio terminates mTLS below the application. Go's
// default transport only upgrades to HTTP/2 over TLS, so without this every
// internal call would fall back to HTTP/1.1 and gRPC framing would fail.
//
// It is a single process-wide value so connections are pooled across all
// internal clients rather than per client.
var h2cTransport = &http2.Transport{
	AllowHTTP: true,
	// AllowHTTP alone is not enough: the transport would still try to wrap the
	// connection in TLS. Replacing the dialer with a plain TCP dial is what
	// actually makes it h2c.
	DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
		d := net.Dialer{Timeout: 3 * time.Second}
		return d.DialContext(ctx, network, addr)
	},
	ReadIdleTimeout: 30 * time.Second,
	PingTimeout:     10 * time.Second,
}
