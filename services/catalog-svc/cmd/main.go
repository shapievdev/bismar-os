// Command catalog-svc serves the product catalog and customer pricing.
package main

import (
	"context"
	"log/slog"
	"os"

	"pro.bismar/aios/services/catalog-svc/internal"
	"pro.bismar/aios/services/gen/bismar/catalog/v1/catalogv1connect"
	"pro.bismar/aios/services/pkg/auth"
	"pro.bismar/aios/services/pkg/cache"
	"pro.bismar/aios/services/pkg/config"
	"pro.bismar/aios/services/pkg/health"
	"pro.bismar/aios/services/pkg/logging"
	bismarotel "pro.bismar/aios/services/pkg/otel"
	"pro.bismar/aios/services/pkg/pg"
	bismarsentry "pro.bismar/aios/services/pkg/sentry"
	"pro.bismar/aios/services/pkg/server"
	"pro.bismar/aios/services/pkg/transport"
)

// version is set at build time via -ldflags.
var version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("catalog-svc failed to start", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	const serviceName = "catalog-svc"
	ctx := context.Background()

	cfg := config.LoadCommon(serviceName, ":9011")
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

	pool, err := pg.Open(ctx, pg.Config{
		DSN:      config.LoadPostgres().DSN(),
		MaxConns: int32(config.Int("PG_MAX_CONNS", 10)),
	}, log)
	if err != nil {
		return err
	}

	valkeyCfg := config.LoadValkey()
	productCache := cache.New(cache.Config{
		Addr:     valkeyCfg.Addr,
		Password: valkeyCfg.Password,
		DB:       valkeyCfg.DB,
		TTL:      valkeyCfg.TTL,
	}, log)

	// Readiness covers both dependencies. Citus is required — without it the
	// service cannot answer at all. Valkey is also listed: a dead cache means
	// every request falls through to the database, which is a capacity problem
	// worth taking the instance out of rotation for.
	registry := health.NewRegistry()
	registry.Register("citus", pool.Ping)
	registry.Register("valkey", productCache.Ping)

	svc := internal.NewService(internal.NewStore(pool), productCache, log)

	// required=false: the caller is usually api-gateway with a verified user
	// context, but orders-svc also calls GetPrices while building an order and
	// does not act on behalf of a user at that moment.
	connectServer, err := transport.NewServer(
		auth.ReceiveInterceptor(false),
		auth.ErrorInterceptor(),
	)
	if err != nil {
		return err
	}
	catalogv1connect.RegisterCatalogServiceHandler(connectServer, svc)

	srv := server.New(server.Options{
		Addr:            cfg.HTTPAddr,
		Log:             log,
		Health:          registry,
		ShutdownTimeout: cfg.ShutdownTimeout,
	})
	transport.Mount(srv.Mux(), connectServer)

	srv.OnShutdown(func(ctx context.Context) error {
		pool.Close()
		return nil
	})
	srv.OnShutdown(func(ctx context.Context) error { return productCache.Close() })
	srv.OnShutdown(func(ctx context.Context) error {
		sentryClient.Flush(2 * cfg.ShutdownTimeout / 3)
		return otelProvider.Shutdown(ctx)
	})

	log.Info("catalog-svc starting",
		slog.String("version", version),
		slog.String("addr", cfg.HTTPAddr))

	return srv.Run(ctx)
}
