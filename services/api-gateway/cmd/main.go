// Command api-gateway is the only externally reachable service.
//
// It verifies the Keycloak JWT, converts it into a user context and forwards
// to the domain services over gRPC. Nothing else is allowed to reach them:
// in compose they publish no ports, in Kubernetes an Istio AuthorizationPolicy
// admits only this service account.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	connect "connectrpc.com/connect/v2"

	"pro.bismar/aios/services/api-gateway/internal"
	"pro.bismar/aios/services/gen/bismar/ai/v1/aiv1connect"
	"pro.bismar/aios/services/gen/bismar/catalog/v1/catalogv1connect"
	"pro.bismar/aios/services/gen/bismar/orders/v1/ordersv1connect"
	"pro.bismar/aios/services/gen/bismar/stock/v1/stockv1connect"
	"pro.bismar/aios/services/pkg/auth"
	"pro.bismar/aios/services/pkg/config"
	"pro.bismar/aios/services/pkg/health"
	"pro.bismar/aios/services/pkg/logging"
	bismarotel "pro.bismar/aios/services/pkg/otel"
	bismarsentry "pro.bismar/aios/services/pkg/sentry"
	"pro.bismar/aios/services/pkg/server"
	"pro.bismar/aios/services/pkg/transport"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("api-gateway failed to start", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	const serviceName = "api-gateway"
	ctx := context.Background()

	cfg := config.LoadCommon(serviceName, ":8010")
	log := logging.New(serviceName, cfg.LogLevel, cfg.LogFormat)
	logging.SetDefault(log)

	otelProvider, err := bismarotel.Setup(ctx, bismarotel.Options{
		ServiceName: serviceName,
		Env:         cfg.Env,
		Endpoint:    cfg.OTLPEndpoint,
		SampleRatio: 1.0,
	})
	if err != nil {
		return err
	}

	sentryClient, err := bismarsentry.Init(bismarsentry.Options{
		DSN:         cfg.SentryDSN,
		ServiceName: serviceName,
		Env:         cfg.Env,
		Release:     version,
	}, log)
	if err != nil {
		return err
	}

	kc := config.LoadKeycloak()
	verifier, err := auth.NewVerifier(ctx, kc.JWKSURL(), kc.Issuer(), kc.Audience)
	if err != nil {
		return err
	}
	log.Info("keycloak verifier ready",
		slog.String("issuer", kc.Issuer()),
		slog.String("jwks_url", kc.JWKSURL()))

	// Each upstream gets its own client so that a slow catalog cannot exhaust
	// the connection pool used for orders.
	catalogClient, err := newUpstream(config.String("CATALOG_SVC_ADDR", "http://catalog-svc:9011"))
	if err != nil {
		return err
	}
	ordersClient, err := newUpstream(config.String("ORDERS_SVC_ADDR", "http://orders-svc:9012"))
	if err != nil {
		return err
	}
	stockClient, err := newUpstream(config.String("STOCK_SVC_ADDR", "http://stock-svc:9013"))
	if err != nil {
		return err
	}
	aiClient, err := newUpstream(config.String("AI_DIRECTORS_SVC_ADDR", "http://ai-directors-svc:9014"))
	if err != nil {
		return err
	}

	connectServer, err := transport.NewServer(
		// The trust boundary: the JWT is checked exactly here.
		auth.GatewayInterceptor(verifier, nil),
		auth.ErrorInterceptor(),
	)
	if err != nil {
		return err
	}

	catalogv1connect.RegisterCatalogServiceHandler(connectServer,
		internal.NewCatalogProxy(catalogv1connect.NewCatalogServiceClient(catalogClient)))
	ordersv1connect.RegisterOrderServiceHandler(connectServer,
		internal.NewOrdersProxy(ordersv1connect.NewOrderServiceClient(ordersClient)))
	stockv1connect.RegisterStockServiceHandler(connectServer,
		internal.NewStockProxy(stockv1connect.NewStockServiceClient(stockClient)))
	aiv1connect.RegisterAiDirectorServiceHandler(connectServer,
		internal.NewAIProxy(aiv1connect.NewAiDirectorServiceClient(aiClient)))

	healthRegistry := health.NewRegistry()
	healthRegistry.Register("keycloak-jwks", func(ctx context.Context) error {
		return probeHTTP(ctx, kc.JWKSURL())
	})
	healthRegistry.Register("catalog-svc", func(ctx context.Context) error {
		return probeHTTP(ctx, config.String("CATALOG_SVC_ADDR", "http://catalog-svc:9011")+"/readyz")
	})
	healthRegistry.Register("orders-svc", func(ctx context.Context) error {
		return probeHTTP(ctx, config.String("ORDERS_SVC_ADDR", "http://orders-svc:9012")+"/readyz")
	})
	healthRegistry.Register("stock-svc", func(ctx context.Context) error {
		return probeHTTP(ctx, config.String("STOCK_SVC_ADDR", "http://stock-svc:9013")+"/readyz")
	})

	allowedOrigins := config.StringSlice("CORS_ALLOWED_ORIGINS",
		[]string{"http://localhost:3000"})

	srv := server.New(server.Options{
		Addr:            cfg.HTTPAddr,
		Log:             log,
		Health:          healthRegistry,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Middleware: func(next http.Handler) http.Handler {
			return internal.CORS(allowedOrigins, next)
		},
	})
	transport.Mount(srv.Mux(), connectServer)

	// Synthetic error endpoint, local only: smoke-core uses it to prove that
	// errors really reach GlitchTip.
	if cfg.Env == "local" {
		srv.HandleFunc("POST /debug/boom", internal.DebugBoomHandler(log,
			func(r *http.Request) error {
				err := bismarsentry.ErrTest
				sentryClient.CaptureError(r.Context(), err,
					map[string]string{"source": "debug-boom"})
				sentryClient.Flush(cfg.ShutdownTimeout / 3)
				return err
			}))
		log.Warn("/debug/boom is enabled because BISMAR_ENV=local")
	}

	srv.OnShutdown(func(ctx context.Context) error {
		sentryClient.Flush(2 * cfg.ShutdownTimeout / 3)
		return otelProvider.Shutdown(ctx)
	})

	log.Info("api-gateway starting",
		slog.String("version", version),
		slog.String("addr", cfg.HTTPAddr))

	return srv.Run(ctx)
}

// newUpstream builds a client for one downstream service.
//
// PropagateInterceptor copies the verified user context into the outbound
// request headers. This is the only place in the system where it is installed:
// identity enters at the gateway and is carried, never re-derived.
func newUpstream(addr string) (*connect.Client, error) {
	return transport.NewClient(addr, auth.PropagateInterceptor())
}

// probeHTTP is a readiness helper: it reports an error unless the URL answers
// with a 2xx.
func probeHTTP(ctx context.Context, url string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("probe %s: %w", url, err)
	}
	resp, err := probeClient.Do(req)
	if err != nil {
		return fmt.Errorf("probe %s: %w", url, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("probe %s: unexpected status %s", url, resp.Status)
	}
	return nil
}

var probeClient = &http.Client{Timeout: 2 * time.Second}
