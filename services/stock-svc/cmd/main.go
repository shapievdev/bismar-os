// Command stock-svc serves stock levels, reservations and the movement journal.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"pro.bismar/aios/services/gen/bismar/stock/v1/stockv1connect"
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
	"pro.bismar/aios/services/pkg/transport"
	"pro.bismar/aios/services/stock-svc/internal"
	"pro.bismar/aios/services/stock-svc/internal/ledger"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("stock-svc failed to start", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	const serviceName = "stock-svc"
	ctx := context.Background()

	cfg := config.LoadCommon(serviceName, ":9013")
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

	journal, err := newLedger(ctx, pool, log)
	if err != nil {
		return err
	}
	log.Info("stock ledger backend selected", slog.String("backend", journal.Backend()))

	registry := schemaregistry.New(config.String("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"))
	outboxWriter := outbox.NewWriter("stock_outbox", serviceName, registry)

	store := internal.NewStore(pool, journal, outboxWriter)
	svc := internal.NewService(store, log)

	healthRegistry := health.NewRegistry()
	healthRegistry.Register("citus", pool.Ping)
	healthRegistry.Register("ledger:"+journal.Backend(), journal.Ping)
	// A missing schema in the registry would only surface on the first order,
	// as a failed reservation. Checking it in readiness turns that into a
	// deployment-time failure instead.
	healthRegistry.Register("schema-registry", func(ctx context.Context) error {
		_, err := registry.SchemaID(ctx, schemaregistry.Subject("bismar.stock.events"))
		return err
	})

	// required=true: every call either comes from api-gateway on behalf of a
	// user, or from a Temporal activity that carries the originating user
	// context forward. An anonymous reservation should never happen.
	connectServer, err := transport.NewServer(
		auth.ReceiveInterceptor(false),
		auth.ErrorInterceptor(),
	)
	if err != nil {
		return err
	}
	stockv1connect.RegisterStockServiceHandler(connectServer, svc)

	srv := server.New(server.Options{
		Addr:            cfg.HTTPAddr,
		Log:             log,
		Health:          healthRegistry,
		ShutdownTimeout: cfg.ShutdownTimeout,
	})
	transport.Mount(srv.Mux(), connectServer)

	srv.OnShutdown(func(context.Context) error { return journal.Close() })
	srv.OnShutdown(func(context.Context) error {
		pool.Close()
		return nil
	})
	srv.OnShutdown(func(ctx context.Context) error {
		sentryClient.Flush(2 * cfg.ShutdownTimeout / 3)
		return otelProvider.Shutdown(ctx)
	})

	log.Info("stock-svc starting",
		slog.String("version", version),
		slog.String("addr", cfg.HTTPAddr))

	return srv.Run(ctx)
}

// newLedger picks the movement journal implementation.
//
// The default is Postgres. The `ydb` compose profile switches the same service
// to YDB without touching the business logic — that is the point of the
// interface in internal/ledger.
func newLedger(ctx context.Context, pool *pg.Pool, log *slog.Logger) (ledger.Ledger, error) {
	backend := config.String("STOCK_LEDGER_BACKEND", "postgres")
	switch backend {
	case "postgres":
		return ledger.NewPostgres(pool), nil
	case "ydb":
		return ledger.NewYDB(ctx, ledger.YDBConfig{
			Endpoint: config.MustString("YDB_ENDPOINT"),
			Database: config.String("YDB_DATABASE", "/local"),
		}, log)
	default:
		return nil, fmt.Errorf(
			"stock-svc: STOCK_LEDGER_BACKEND=%q is not supported (want postgres or ydb)",
			backend)
	}
}
