// Command ai-directors-svc serves the AI directors: the agent loop, the
// proposal store and the Temporal worker that waits for human approval.
//
// The worker lives in the same process as the service on purpose. Unlike
// the order workflow — which must keep running while orders-svc is
// redeployed — the proposal workflow has exactly one producer and one
// consumer, both here, and splitting it would add a deployable whose only
// job is to wait for a signal.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"pro.bismar/aios/services/ai-directors-svc/internal"
	"pro.bismar/aios/services/gen/bismar/ai/v1/aiv1connect"
	"pro.bismar/aios/services/pkg/auth"
	"pro.bismar/aios/services/pkg/cache"
	"pro.bismar/aios/services/pkg/config"
	"pro.bismar/aios/services/pkg/health"
	"pro.bismar/aios/services/pkg/logging"
	bismarotel "pro.bismar/aios/services/pkg/otel"
	"pro.bismar/aios/services/pkg/pg"
	bismarsentry "pro.bismar/aios/services/pkg/sentry"
	"pro.bismar/aios/services/pkg/server"
	"pro.bismar/aios/services/pkg/temporalclient"
	"pro.bismar/aios/services/pkg/transport"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("ai-directors-svc failed to start", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	const serviceName = "ai-directors-svc"
	ctx := context.Background()

	cfg := config.LoadCommon(serviceName, ":9014")
	log := logging.New(serviceName, cfg.LogLevel, cfg.LogFormat)
	logging.SetDefault(log)

	otelProvider, err := bismarotel.Setup(ctx, bismarotel.Options{
		ServiceName: serviceName,
		Env:         cfg.Env,
		Endpoint:    cfg.OTLPEndpoint,
		// Полная выборка: трейс агентного вызова — это и есть то, по чему
		// разбирают его ответ. Сэмплирование здесь означало бы «иногда
		// нельзя узнать, откуда взялась цифра».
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
		MaxConns: int32(config.Int("PG_MAX_CONNS", 5)),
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

	// Своя очередь задач, не bismar-orders: воркер одобрений и воркер
	// заказов масштабируются и падают независимо, а общая очередь
	// заставила бы каждого из них уметь обрабатывать чужие типы.
	taskQueue := config.String("AI_TASK_QUEUE", "bismar-ai")
	proposals := internal.NewProposalStore(pool, temporalClient, taskQueue, log)

	// Источник токенов сервисных учёток директоров. Каждый инструмент
	// ходит в данные с токеном своего директора, поэтому row-level
	// security в Cube применяется к агенту так же, как к человеку.
	keycloakCfg := config.LoadKeycloak()
	tokens := internal.NewTokenSource(internal.KeycloakConfig{
		BaseURL:      keycloakCfg.InternalURL,
		Realm:        keycloakCfg.Realm,
		ClientID:     config.String("KEYCLOAK_AI_CLIENT_ID", "ai-directors"),
		ClientSecret: config.MustString("KC_CLIENT_SECRET_AI_DIRECTORS"),
		Password:     config.MustString("KEYCLOAK_DEMO_PASSWORD"),
	})

	gatewayURL := config.String("LLM_BASE_URL", "http://litellm:4000")
	gatewayKey := config.MustString("LLM_API_KEY")

	embeddings := internal.NewEmbeddingClient(
		gatewayURL, gatewayKey,
		config.String("LLM_EMBED_MODEL", "bismar-embed"),
	)

	toolbox := internal.NewToolbox(
		internal.NewCubeClient(
			config.String("CUBE_API_URL", "http://cube:4000"), tokens, log),
		internal.NewQdrantClient(
			config.String("QDRANT_URL", "http://qdrant:6333"),
			config.String("QDRANT_COLLECTION", "bismar_knowledge"),
			embeddings, log),
		internal.NewForecastClient(
			config.String("DEMAND_FORECAST_URL", "http://demand-forecast:8000")),
		proposals,
		log,
	)

	llm := internal.NewLLMClient(
		gatewayURL, gatewayKey,
		config.String("LLM_CHAT_MODEL", "bismar-chat"),
		log,
	)

	agent := internal.NewAgent(llm, toolbox,
		config.Int("AGENT_MAX_ITERATIONS", 5), log)

	// История диалогов живёт в Valkey с собственным TTL: разговор,
	// к которому не возвращались два часа, продолжать незачем, а
	// хранить его в Postgres означало бы писать в БД на каждый вопрос.
	valkeyCfg := config.LoadValkey()
	conversations := cache.New(cache.Config{
		Addr:     valkeyCfg.Addr,
		Password: valkeyCfg.Password,
		DB:       valkeyCfg.DB,
		TTL:      config.Duration("CONVERSATION_TTL", 2*time.Hour),
	}, log)

	svc, err := internal.NewService(agent, proposals, conversations, log)
	if err != nil {
		return err
	}

	activities := internal.NewActivities(pool, proposals, agent, log)
	w := worker.New(temporalClient, taskQueue, worker.Options{
		MaxConcurrentActivityExecutionSize:     5,
		MaxConcurrentWorkflowTaskExecutionSize: 5,
	})
	w.RegisterWorkflowWithOptions(internal.AgentProposal, workflow.RegisterOptions{
		Name: internal.WorkflowTypeAgentProposal,
	})
	w.RegisterActivityWithOptions(activities.ExecuteApprovedAction,
		activity.RegisterOptions{Name: internal.ActivityExecuteApprovedAction})
	w.RegisterActivityWithOptions(activities.MarkProposalStatus,
		activity.RegisterOptions{Name: internal.ActivityMarkProposalStatus})
	// Утренняя сводка: workflow запускается Temporal Schedule
	// (scripts/temporal-schedules.sh), но доступен и вручную.
	w.RegisterWorkflowWithOptions(internal.DailyDirectorSummary, workflow.RegisterOptions{
		Name: internal.WorkflowTypeDailySummary,
	})
	w.RegisterActivityWithOptions(activities.GenerateDailySummary,
		activity.RegisterOptions{Name: internal.ActivityGenerateSummary})

	if err := w.Start(); err != nil {
		return err
	}
	log.Info("temporal worker started", slog.String("task_queue", taskQueue))

	healthRegistry := health.NewRegistry()
	healthRegistry.Register("citus", pool.Ping)
	healthRegistry.Register("agent_proposals", proposals.Ping)
	healthRegistry.Register("valkey", conversations.Ping)
	healthRegistry.Register("temporal", func(ctx context.Context) error {
		return temporalclient.Check(ctx, temporalClient)
	})
	// Шлюз в readiness: без него сервис принимал бы вопросы и отвечал
	// на каждый ошибкой. С ним — не получает трафик, пока не может
	// работать.
	healthRegistry.Register("llm-gateway", llm.Ping)
	healthRegistry.Register("qdrant", toolbox.PingKnowledge)

	connectServer, err := transport.NewServer(
		auth.ReceiveInterceptor(false),
		auth.ErrorInterceptor(),
	)
	if err != nil {
		return err
	}
	aiv1connect.RegisterAiDirectorServiceHandler(connectServer, svc)

	srv := server.New(server.Options{
		Addr:            cfg.HTTPAddr,
		Log:             log,
		Health:          healthRegistry,
		ShutdownTimeout: cfg.ShutdownTimeout,
	})
	transport.Mount(srv.Mux(), connectServer)

	srv.OnShutdown(func(context.Context) error {
		w.Stop()
		temporalClient.Close()
		return nil
	})
	srv.OnShutdown(func(context.Context) error {
		pool.Close()
		return conversations.Close()
	})
	srv.OnShutdown(func(ctx context.Context) error {
		sentryClient.Flush(2 * cfg.ShutdownTimeout / 3)
		return otelProvider.Shutdown(ctx)
	})

	log.Info("ai-directors-svc starting",
		slog.String("version", version),
		slog.String("addr", cfg.HTTPAddr))

	return srv.Run(ctx)
}
