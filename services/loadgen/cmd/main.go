// Command loadgen generates orders and anomaly scenarios through api-gateway.
//
// It deliberately goes through the public API rather than writing to the
// database: a generator that bypasses the gateway would exercise none of the
// authorization, pricing or outbox logic, and the data it produced would not
// match what a real order looks like downstream.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"pro.bismar/aios/services/gen/bismar/catalog/v1/catalogv1connect"
	"pro.bismar/aios/services/gen/bismar/orders/v1/ordersv1connect"
	"pro.bismar/aios/services/loadgen/internal"
	"pro.bismar/aios/services/pkg/config"
	"pro.bismar/aios/services/pkg/logging"
	bismarotel "pro.bismar/aios/services/pkg/otel"
	"pro.bismar/aios/services/pkg/transport"
)

func main() {
	if err := run(); err != nil {
		slog.Error("loadgen failed", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	const serviceName = "loadgen"

	ctx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := config.LoadCommon(serviceName, ":0")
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
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
		defer cancel()
		if err := otelProvider.Shutdown(shutdownCtx); err != nil {
			log.Error("otel shutdown", slog.Any("error", err))
		}
	}()

	gatewayURL := config.String("API_GATEWAY_URL", "http://api-gateway:8010")
	client, err := transport.NewClient(gatewayURL)
	if err != nil {
		return err
	}

	tokens := internal.NewKeycloakTokens(
		config.String("KEYCLOAK_URL", "http://keycloak:8080"),
		config.String("KEYCLOAK_REALM", "bismar"),
		// The public web client is reused: a separate confidential client just
		// for the generator would be another secret to manage for no gain.
		config.String("KEYCLOAK_LOADGEN_CLIENT_ID", "web"),
		config.MustString("KEYCLOAK_DEMO_PASSWORD"),
	)

	generator := internal.NewGenerator(
		ordersv1connect.NewOrderServiceClient(client),
		catalogv1connect.NewCatalogServiceClient(client),
		tokens,
		internal.Config{
			Scenario:    internal.Scenario(config.String("LOADGEN_SCENARIO", "normal")),
			RPS:         float64(config.Int("LOADGEN_RPS", 2)),
			Duration:    config.Duration("LOADGEN_DURATION", 0),
			WarehouseID: config.String("LOADGEN_WAREHOUSE", "WH-001"),
		},
		log,
	)

	stats, err := generator.Run(ctx)
	if err != nil {
		return err
	}

	// Printed in a stable shape so scripts/smoke/*.sh can parse it.
	fmt.Printf("loadgen_result attempted=%d created=%d rejected=%d failed=%d total_minor=%d\n",
		stats.Attempted.Load(), stats.Created.Load(),
		stats.Rejected.Load(), stats.Failed.Load(), stats.TotalMinor.Load())

	if stats.Failed.Load() > 0 {
		return fmt.Errorf("loadgen: %d requests failed for non-business reasons",
			stats.Failed.Load())
	}
	return nil
}
