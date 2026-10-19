// Command workflows runs the Temporal worker: the OrderFulfillment workflow
// and its activities.
//
// It is a separate deployable from orders-svc on purpose. The worker has to be
// able to replay history for workflows started by any previous version of
// orders-svc, so its release cycle is independent — and when it is down,
// orders are still accepted and simply queue up in Temporal.
package main

import (
	"context"
	"log/slog"
	"os"

	"go.temporal.io/sdk/worker"

	"pro.bismar/aios/services/gen/bismar/orders/v1/ordersv1connect"
	"pro.bismar/aios/services/gen/bismar/stock/v1/stockv1connect"
	"pro.bismar/aios/services/pkg/config"
	"pro.bismar/aios/services/pkg/health"
	"pro.bismar/aios/services/pkg/logging"
	bismarotel "pro.bismar/aios/services/pkg/otel"
	bismarsentry "pro.bismar/aios/services/pkg/sentry"
	"pro.bismar/aios/services/pkg/server"
	"pro.bismar/aios/services/pkg/temporalclient"
	"pro.bismar/aios/services/pkg/transport"
	"pro.bismar/aios/services/workflows/internal"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("workflows worker failed to start", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	const serviceName = "workflows"
	ctx := context.Background()

	cfg := config.LoadCommon(serviceName, ":9015")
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

	temporalClient, err := temporalclient.Dial(ctx, temporalclient.Options{
		HostPort:  config.String("TEMPORAL_ADDRESS", "temporal:7233"),
		Namespace: config.String("TEMPORAL_NAMESPACE", "bismar"),
		Log:       log,
	})
	if err != nil {
		return err
	}

	stockConnect, err := transport.NewClient(
		config.String("STOCK_SVC_ADDR", "http://stock-svc:9013"))
	if err != nil {
		return err
	}
	ordersConnect, err := transport.NewClient(
		config.String("ORDERS_SVC_ADDR", "http://orders-svc:9012"))
	if err != nil {
		return err
	}

	activities := internal.NewActivities(
		stockv1connect.NewStockServiceClient(stockConnect),
		ordersv1connect.NewOrderServiceClient(ordersConnect),
		log,
	)

	taskQueue := config.String("TEMPORAL_TASK_QUEUE", "bismar-orders")
	w := worker.New(temporalClient, taskQueue, worker.Options{
		// Modest concurrency: this worker is I/O bound and runs next to the
		// rest of the stack on a laptop.
		MaxConcurrentActivityExecutionSize:     10,
		MaxConcurrentWorkflowTaskExecutionSize: 10,
		EnableSessionWorker:                    false,
	})

	w.RegisterWorkflowWithOptions(internal.OrderFulfillment, workflowOptions())
	w.RegisterActivityWithOptions(activities.ReserveStock, activityOptions(internal.ActivityReserveStock))
	w.RegisterActivityWithOptions(activities.ReleaseStock, activityOptions(internal.ActivityReleaseStock))
	w.RegisterActivityWithOptions(activities.ConfirmOrder, activityOptions(internal.ActivityConfirmOrder))
	w.RegisterActivityWithOptions(activities.CancelOrder, activityOptions(internal.ActivityCancelOrder))
	w.RegisterActivityWithOptions(activities.SetOrderStatus, activityOptions(internal.ActivitySetOrderStatus))

	if err := w.Start(); err != nil {
		return err
	}
	log.Info("temporal worker started",
		slog.String("version", version),
		slog.String("task_queue", taskQueue))

	// The worker has no RPC surface of its own, but it still needs health
	// endpoints so Kubernetes and compose can tell whether it is usable.
	healthRegistry := health.NewRegistry()
	healthRegistry.Register("temporal", func(ctx context.Context) error {
		return temporalclient.Check(ctx, temporalClient)
	})

	srv := server.New(server.Options{
		Addr:            cfg.HTTPAddr,
		Log:             log,
		Health:          healthRegistry,
		ShutdownTimeout: cfg.ShutdownTimeout,
	})

	srv.OnShutdown(func(context.Context) error {
		// Stop polling first, then close the client: the reverse order makes
		// in-flight activities fail with a closed connection.
		w.Stop()
		temporalClient.Close()
		return nil
	})
	srv.OnShutdown(func(ctx context.Context) error {
		sentryClient.Flush(2 * cfg.ShutdownTimeout / 3)
		return otelProvider.Shutdown(ctx)
	})

	return srv.Run(ctx)
}
