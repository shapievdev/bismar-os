package internal

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var tracer = otel.Tracer("pro.bismar/aios/services/ai-directors-svc")

// ToolSchema is the JSON Schema description sent to the model.
type ToolSchema struct {
	Type     string         `json:"type"`
	Function FunctionSchema `json:"function"`
}

// FunctionSchema describes one callable function.
type FunctionSchema struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

// ToolResult is what a tool returns to the model, plus what we keep for
// the response: references the user can verify independently.
type ToolResult struct {
	// JSON goes back into the conversation for the model.
	JSON string
	// Metrics and Knowledge are surfaced in the API response so the user
	// can check the numbers and open the cited document. An answer whose
	// sources cannot be checked is worth less than no answer.
	Metrics   []MetricRef
	Knowledge []KnowledgeRef
	Duration  time.Duration
}

// MetricRef is a number taken from Cube, together with the query that
// produced it.
type MetricRef struct {
	Measure   string `json:"measure"`
	Value     string `json:"value"`
	CubeQuery string `json:"cube_query"`
}

// KnowledgeRef is a citation from the knowledge base.
type KnowledgeRef struct {
	Document string  `json:"document"`
	Section  string  `json:"section"`
	Excerpt  string  `json:"excerpt"`
	Score    float64 `json:"score"`
}

// Toolbox executes the tools available to directors.
type Toolbox struct {
	cube     *CubeClient
	qdrant   *QdrantClient
	forecast *ForecastClient
	proposal *ProposalStore
	log      *slog.Logger
}

// NewToolbox builds the toolbox.
func NewToolbox(
	cube *CubeClient,
	qdrant *QdrantClient,
	forecast *ForecastClient,
	proposals *ProposalStore,
	log *slog.Logger,
) *Toolbox {
	return &Toolbox{cube: cube, qdrant: qdrant, forecast: forecast, proposal: proposals, log: log}
}

// PingKnowledge is used as a readiness check.
//
// It verifies the collection exists, not just that Qdrant answers: an
// empty Qdrant is up and useless, and the resulting answers would cite
// no regulations at all while looking perfectly normal.
func (t *Toolbox) PingKnowledge(ctx context.Context) error {
	return t.qdrant.Ping(ctx)
}

// Schemas returns the tool schemas a director may use.
func (t *Toolbox) Schemas(director Director) []ToolSchema {
	all := map[string]ToolSchema{
		ToolQueryMetrics: {
			Type: "function",
			Function: FunctionSchema{
				Name: ToolQueryMetrics,
				Description: "Запросить метрику из семантического слоя Cube. " +
					"Единственный допустимый источник цифр: любое число в ответе " +
					"должно приходить отсюда.",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"measure": map[string]any{
							"type": "string",
							"description": "Метрика Cube. Доступны: sales.revenue, " +
								"sales.margin, sales.margin_percent, sales.orders_count, " +
								"sales.average_order_value, plan_execution.execution_percent, " +
								"stock.stock_value, stock.available, stock.avg_days_to_runout.",
							"default": "sales.revenue",
						},
						"dimension": map[string]any{
							"type": "string",
							"description": "Разрез: sales.region, sales.category, " +
								"sales.manager_id, stock.warehouse_id, stock.runout_bucket. " +
								"Пустая строка — без разреза.",
							"default": "",
						},
						"date_range": map[string]any{
							"type": "string",
							"description": "Период: yesterday, last 7 days, last 30 days, " +
								"last 90 days, last 365 days, this month.",
							"default": "last 30 days",
						},
					},
					"required": []string{"measure"},
				},
			},
		},

		ToolSearchKnowledge: {
			Type: "function",
			Function: FunctionSchema{
				Name: ToolSearchKnowledge,
				Description: "Найти правило в регламентах компании по смыслу запроса. " +
					"Возвращает фрагменты с названием документа и раздела — на них " +
					"обязательно нужно ссылаться в ответе.",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"query": map[string]any{
							"type":        "string",
							"description": "Вопрос или формулировка для семантического поиска.",
						},
						"limit": map[string]any{
							"type":        "integer",
							"description": "Сколько фрагментов вернуть, не больше 5.",
							"default":     3,
						},
					},
					"required": []string{"query"},
				},
			},
		},

		ToolForecastDemand: {
			Type: "function",
			Function: FunctionSchema{
				Name:        ToolForecastDemand,
				Description: "Получить прогноз спроса по позиции на заданный горизонт.",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"sku": map[string]any{
							"type":        "string",
							"description": "Артикул, например SKU-000123.",
						},
						"horizon_days": map[string]any{
							"type":        "integer",
							"description": "Горизонт прогноза в днях.",
							"default":     14,
						},
					},
					"required": []string{"sku"},
				},
			},
		},

		ToolProposeAction: {
			Type: "function",
			Function: FunctionSchema{
				Name: ToolProposeAction,
				Description: "Создать предложение, которое ждёт одобрения человека. " +
					"ЕДИНСТВЕННЫЙ способ инициировать изменение: выполнять изменяющие " +
					"действия напрямую запрещено.",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"action_type": map[string]any{
							"type": "string",
							"description": "Тип действия: replenish_stock, review_customer_terms, " +
								"review_stock, escalate_anomaly.",
						},
						"title": map[string]any{
							"type":        "string",
							"description": "Краткая формулировка предложения.",
						},
						"rationale": map[string]any{
							"type":        "string",
							"description": "Обоснование со ссылкой на цифры и регламент.",
						},
						"payload": map[string]any{
							"type":        "object",
							"description": "Параметры действия, например sku и количество.",
						},
					},
					"required": []string{"action_type", "title", "rationale"},
				},
			},
		},
	}

	out := make([]ToolSchema, 0, len(director.Tools))
	for _, name := range director.Tools {
		if schema, ok := all[name]; ok {
			out = append(out, schema)
		}
	}
	return out
}

// Execute runs one tool call.
//
// Every call becomes its own span: that is what makes "why did the agent
// answer that" answerable after the fact. The span carries the arguments
// and the duration, and the LLM calls around it carry token counts.
func (t *Toolbox) Execute(
	ctx context.Context,
	director Director,
	name string,
	argumentsJSON string,
) ToolResult {
	ctx, span := tracer.Start(ctx, "tool."+name,
		trace.WithAttributes(
			attribute.String("bismar.director", director.Name),
			attribute.String("bismar.tool", name),
			attribute.String("bismar.tool.arguments", truncate(argumentsJSON, 500)),
		))
	defer span.End()

	started := time.Now()

	// A director must not call a tool it was not given. The model sees
	// only its own schemas, but a prompt-injection attempt could make it
	// name another tool, and nothing else would stop it.
	if !director.HasTool(name) {
		span.SetStatus(codes.Error, "инструмент не разрешён этому директору")
		return ToolResult{
			JSON: errorJSON(fmt.Sprintf(
				"инструмент %s не доступен директору «%s»", name, director.Name)),
			Duration: time.Since(started),
		}
	}

	var args map[string]any
	if argumentsJSON != "" {
		if err := json.Unmarshal([]byte(argumentsJSON), &args); err != nil {
			span.SetStatus(codes.Error, "не удалось разобрать аргументы")
			return ToolResult{
				JSON: errorJSON(fmt.Sprintf(
					"аргументы инструмента %s не являются корректным JSON: %v", name, err)),
				Duration: time.Since(started),
			}
		}
	}

	var result ToolResult
	switch name {
	case ToolQueryMetrics:
		result = t.queryMetrics(ctx, director, args)
	case ToolSearchKnowledge:
		result = t.searchKnowledge(ctx, args)
	case ToolForecastDemand:
		result = t.forecastDemand(ctx, args)
	case ToolProposeAction:
		result = t.proposeAction(ctx, director, args)
	default:
		result = ToolResult{JSON: errorJSON("неизвестный инструмент " + name)}
	}

	result.Duration = time.Since(started)
	span.SetAttributes(
		attribute.Int64("bismar.tool.duration_ms", result.Duration.Milliseconds()),
		attribute.Int("bismar.tool.metrics", len(result.Metrics)),
		attribute.Int("bismar.tool.knowledge", len(result.Knowledge)),
	)
	return result
}

func (t *Toolbox) queryMetrics(ctx context.Context, director Director, args map[string]any) ToolResult {
	measure := stringArg(args, "measure", "sales.revenue")
	dimension := stringArg(args, "dimension", "")
	dateRange := stringArg(args, "date_range", "last 30 days")

	// Запрос уходит с токеном СЕРВИСНОЙ УЧЁТКИ директора, а не от имени
	// сервиса: Cube применит ту же row-level security, что применил бы
	// к человеку с этой ролью. Ограничение видимости агента обеспечивает
	// токен, а не формулировка промпта.
	rows, rawQuery, err := t.cube.Load(ctx, director, measure, dimension, dateRange)
	if err != nil {
		t.log.WarnContext(ctx, "query_metrics не удался",
			slog.String("measure", measure), slog.Any("error", err))
		return ToolResult{JSON: errorJSON(fmt.Sprintf(
			"не удалось получить метрику %s: %v", measure, err))}
	}

	metrics := make([]MetricRef, 0, len(rows))
	for _, row := range rows {
		label := row.Dimension
		if label == "" {
			label = "итого"
		}
		metrics = append(metrics, MetricRef{
			Measure:   fmt.Sprintf("%s (%s)", measure, label),
			Value:     row.Value,
			CubeQuery: rawQuery,
		})
	}

	payload := map[string]any{
		"measure":    measure,
		"dimension":  dimension,
		"date_range": dateRange,
		"rows":       rows,
		"cube_query": json.RawMessage(rawQuery),
	}
	if len(rows) == 1 && rows[0].Dimension == "" {
		payload["total"] = rows[0].Value
	}

	return ToolResult{JSON: mustJSON(payload), Metrics: metrics}
}

func (t *Toolbox) searchKnowledge(ctx context.Context, args map[string]any) ToolResult {
	query := stringArg(args, "query", "")
	if strings.TrimSpace(query) == "" {
		return ToolResult{JSON: errorJSON("пустой запрос к базе знаний")}
	}
	limit := intArg(args, "limit", 3)
	if limit <= 0 || limit > 5 {
		limit = 3
	}

	hits, err := t.qdrant.Search(ctx, query, limit)
	if err != nil {
		t.log.WarnContext(ctx, "search_knowledge не удался", slog.Any("error", err))
		return ToolResult{JSON: errorJSON(fmt.Sprintf(
			"поиск по базе знаний не удался: %v. Проверьте, что выполнена "+
				"индексация (make index-knowledge).", err))}
	}

	return ToolResult{
		JSON:      mustJSON(map[string]any{"query": query, "results": hits}),
		Knowledge: hits,
	}
}

func (t *Toolbox) forecastDemand(ctx context.Context, args map[string]any) ToolResult {
	sku := strings.ToUpper(strings.TrimSpace(stringArg(args, "sku", "")))
	if sku == "" {
		return ToolResult{JSON: errorJSON(
			"не указан артикул: укажите SKU в формате SKU-000123")}
	}
	horizon := intArg(args, "horizon_days", 14)

	forecast, err := t.forecast.Predict(ctx, sku, horizon)
	if err != nil {
		t.log.WarnContext(ctx, "forecast_demand не удался",
			slog.String("sku", sku), slog.Any("error", err))
		return ToolResult{JSON: errorJSON(fmt.Sprintf(
			"прогноз по %s недоступен: %v", sku, err))}
	}

	return ToolResult{JSON: mustJSON(forecast)}
}

func (t *Toolbox) proposeAction(ctx context.Context, director Director, args map[string]any) ToolResult {
	actionType := stringArg(args, "action_type", "")
	title := stringArg(args, "title", "")
	rationale := stringArg(args, "rationale", "")

	if actionType == "" || title == "" {
		return ToolResult{JSON: errorJSON(
			"предложение требует action_type и title")}
	}

	payload := map[string]any{}
	if raw, ok := args["payload"].(map[string]any); ok {
		payload = raw
	}

	proposal, err := t.proposal.Create(ctx, CreateProposalInput{
		Director:   director,
		ActionType: actionType,
		Title:      title,
		Rationale:  rationale,
		Payload:    payload,
	})
	if err != nil {
		t.log.ErrorContext(ctx, "не удалось создать предложение",
			slog.String("action_type", actionType), slog.Any("error", err))
		return ToolResult{JSON: errorJSON(fmt.Sprintf(
			"не удалось создать предложение: %v", err))}
	}

	return ToolResult{JSON: mustJSON(map[string]any{
		"proposal_id": proposal.ID,
		"title":       proposal.Title,
		"status":      "AWAITING_APPROVAL",
		"workflow_id": proposal.WorkflowID,
		"note": "Предложение создано и ожидает одобрения человека. " +
			"Действие НЕ выполнено.",
	})}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func stringArg(args map[string]any, key, fallback string) string {
	if v, ok := args[key].(string); ok && v != "" {
		return v
	}
	return fallback
}

func intArg(args map[string]any, key string, fallback int) int {
	switch v := args[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case string:
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil {
			return n
		}
	}
	return fallback
}

// errorJSON returns a tool error in a shape the model can act on.
//
// An error is returned to the model rather than failing the request: the
// agent should be able to say "metrics are unavailable" instead of the
// user getting a 500. The `error` key is what the prompt tells it to
// surface honestly.
func errorJSON(message string) string {
	return mustJSON(map[string]any{"error": message})
}

func mustJSON(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return `{"error":"не удалось сериализовать результат инструмента"}`
	}
	return string(data)
}

func truncate(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return s[:limit] + "…"
}

// httpJSON performs a JSON request and decodes the response.
// Shared by the Cube, Qdrant and forecast clients.
func httpJSON(
	ctx context.Context,
	client *http.Client,
	method, endpoint string,
	headers map[string]string,
	body any,
	out any,
) error {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("сериализация запроса: %w", err)
		}
		reader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return fmt.Errorf("формирование запроса: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("запрос к %s: %w", redactURL(endpoint), err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s вернул %s: %s",
			redactURL(endpoint), resp.Status, strings.TrimSpace(string(snippet)))
	}

	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("разбор ответа %s: %w", redactURL(endpoint), err)
	}
	return nil
}

// redactURL strips the query string from a URL before it goes into an
// error message: Cube queries are passed as a query parameter and can be
// long, and tokens must never end up in logs.
func redactURL(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	parsed.RawQuery = ""
	return parsed.String()
}
