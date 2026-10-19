// Command orders-svc creates orders and drives their fulfillment workflow.
package main

import (
	"context"
	"log/slog"
	"os"

	"pro.bismar/aios/services/gen/bismar/catalog/v1/catalogv1connect"
	"pro.bismar/aios/services/gen/bismar/orders/v1/ordersv1connect"
	"pro.bismar/aios/services/orders-svc/internal"
	"pro.bismar/aios/services/pkg/auth"
	"pro.bismar/aios/services/pkg/config"
	"pro.bismar/aios/services/pkg/health"
	"pro.bismar/aios/services/pkg/logging"
	bismarotel "pro.bismar/aios/services/pkg/otel"
	"pro.bismar/aios/services/pkg/outbox"
	"pro.bismar/aios/services/pkg/pg"
	"pro.bismar/aios/services/pkg/schemaregistry"
	bismarsentry "pro.bismar/aios/services/pkg/sentry"
	"pro.bismar/aios/services/pkg/server"
	"pro.bismar/aios/services/pkg/temporalclient"
	"pro.bismar/aios/services/pkg/transport"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("orders-svc failed to start", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	const serviceName = "orders-svc"
	ctx := context.Background()

	cfg := config.LoadCommon(serviceName, ":9012")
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

	registry := schemaregistry.New(
		config.String("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"))
	outboxWriter := outbox.NewWriter("orders_outbox", serviceName, registry)

	catalogConnect, err := transport.NewClient(
		config.String("CATALOG_SVC_ADDR", "http://catalog-svc:9011"),
		// Forward the caller's identity: catalog-svc applies the customer's
		// special conditions, and those are per-customer data.
		auth.PropagateInterceptor(),
	)
	if err != nil {
		return err
	}
	catalogClient := catalogv1connect.NewCatalogServiceClient(catalogConnect)

	temporalClient, err := temporalclient.Dial(ctx, temporalclient.Options{
		HostPort:  config.String("TEMPORAL_ADDRESS", "temporal:7233"),
		Namespace: config.String("TEMPORAL_NAMESPACE", "bismar"),
		Log:       log,
	})
	if err != nil {
		return err
	}

	svc := internal.NewService(internal.Options{
		Store:             internal.NewStore(pool, outboxWriter),
		Catalog:           catalogClient,
		Temporal:          temporalClient,
		TaskQueue:         config.String("TEMPORAL_TASK_QUEUE", "bismar-orders"),
		ApprovalThreshold: config.Int64("ORDER_APPROVAL_THRESHOLD", 500000),
		Log:               log,
	})

	healthRegistry := health.NewRegistry()
	healthRegistry.Register("citus", pool.Ping)
	healthRegistry.Register("temporal", func(ctx context.Context) error {
		return temporalclient.Check(ctx, temporalClient)
	})
	healthRegistry.Register("schema-registry", func(ctx context.Context) error {
		_, err := registry.SchemaID(ctx, schemaregistry.Subject("bismar.orders.events"))
		return err
	})

	// required=true: every order is created on behalf of a user, and the
	// Temporal activities carry that user context forward. An order with no
	// identity attached must not be possible.
	connectServer, err := transport.NewServer(
		auth.ReceiveInterceptor(true),
		auth.ErrorInterceptor(),
	)
	if err != nil {
		return err
	}
	ordersv1connect.RegisterOrderServiceHandler(connectServer, svc)

	srv := server.New(server.Options{
		Addr:            cfg.HTTPAddr,
		Log:             log,
		Health:          healthRegistry,
		ShutdownTimeout: cfg.ShutdownTimeout,
	})
	transport.Mount(srv.Mux(), connectServer)

	srv.OnShutdown(func(context.Context) error {
		temporalClient.Close()
		return nil
	})
	srv.OnShutdown(func(context.Context) error {
		pool.Close()
		return nil
	})
	srv.OnShutdown(func(ctx context.Context) error {
		sentryClient.Flush(2 * cfg.ShutdownTimeout / 3)
		return otelProvider.Shutdown(ctx)
	})

	log.Info("orders-svc starting",
		slog.String("version", version),
		slog.String("addr", cfg.HTTPAddr),
		slog.Int64("approval_threshold_minor", config.Int64("ORDER_APPROVAL_THRESHOLD", 500000)))

	return srv.Run(ctx)
}
