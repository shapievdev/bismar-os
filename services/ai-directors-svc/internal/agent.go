package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Agent runs the tool-calling loop against the LLM gateway.
type Agent struct {
	llm          *LLMClient
	tools        *Toolbox
	maxIteration int
	log          *slog.Logger
}

// NewAgent builds the agent.
func NewAgent(llm *LLMClient, tools *Toolbox, maxIterations int, log *slog.Logger) *Agent {
	if maxIterations <= 0 {
		maxIterations = 5
	}
	return &Agent{llm: llm, tools: tools, maxIteration: maxIterations, log: log}
}

// AnswerRequest is one question to a director.
type AnswerRequest struct {
	Director Director
	Question string
	// History is the prior conversation, empty for a new one.
	History []Message
}

// Answer is the agent's result.
type Answer struct {
	Text      string
	Metrics   []MetricRef
	Knowledge []KnowledgeRef
	ToolCalls []ToolCallRecord
	Model     string

	InputTokens  int64
	OutputTokens int64

	// History to persist for the next turn.
	History []Message
}

// ToolCallRecord is one tool invocation, surfaced in the API response so
// the user can see what the agent actually did rather than trusting prose.
type ToolCallRecord struct {
	Name       string
	Arguments  string
	Result     string
	DurationMs int64
}

// Run executes the agent loop.
//
// The loop is bounded by maxIteration. That bound is not a performance
// guard — it is a correctness guard: a model that keeps requesting the
// same tool would otherwise loop until the request times out, and the
// user would see nothing at all. On hitting the bound the agent answers
// with what it has and says so.
func (a *Agent) Run(ctx context.Context, req AnswerRequest) (Answer, error) {
	ctx, span := tracer.Start(ctx, "agent.run",
		trace.WithAttributes(
			attribute.String("bismar.director", req.Director.Name),
			attribute.String("bismar.director.role", req.Director.Role),
		))
	defer span.End()

	messages := make([]Message, 0, len(req.History)+4)
	if len(req.History) == 0 {
		messages = append(messages, Message{
			Role:    "system",
			Content: req.Director.SystemPrompt,
		})
	} else {
		messages = append(messages, req.History...)
	}
	messages = append(messages, Message{Role: "user", Content: req.Question})

	schemas := a.tools.Schemas(req.Director)

	answer := Answer{}

	for iteration := 1; iteration <= a.maxIteration; iteration++ {
		completion, err := a.llm.Chat(ctx, ChatArgs{
			Messages: messages,
			Tools:    schemas,
		})
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
			return Answer{}, fmt.Errorf(
				"обращение к LLM-шлюзу на итерации %d: %w", iteration, err)
		}

		answer.Model = completion.Model
		answer.InputTokens += completion.InputTokens
		answer.OutputTokens += completion.OutputTokens

		// Нет вызовов инструментов — значит модель готова отвечать текстом.
		if len(completion.ToolCalls) == 0 {
			answer.Text = strings.TrimSpace(completion.Content)
			if answer.Text == "" {
				answer.Text = "Модель вернула пустой ответ. " +
					"Проверьте доступность LLM-шлюза."
			}
			messages = append(messages, Message{
				Role:    "assistant",
				Content: completion.Content,
			})
			answer.History = messages
			span.SetAttributes(
				attribute.Int("bismar.agent.iterations", iteration),
				attribute.Int64("gen_ai.usage.input_tokens", answer.InputTokens),
				attribute.Int64("gen_ai.usage.output_tokens", answer.OutputTokens),
			)
			return answer, nil
		}

		// Сообщение модели с вызовами идёт в историю ДО результатов:
		// OpenAI-совместимый протокол требует, чтобы каждому
		// tool-сообщению предшествовал assistant с соответствующим
		// tool_call_id.
		messages = append(messages, Message{
			Role:      "assistant",
			Content:   completion.Content,
			ToolCalls: completion.ToolCalls,
		})

		for _, call := range completion.ToolCalls {
			result := a.tools.Execute(ctx, req.Director,
				call.Function.Name, call.Function.Arguments)

			answer.Metrics = append(answer.Metrics, result.Metrics...)
			answer.Knowledge = append(answer.Knowledge, result.Knowledge...)
			answer.ToolCalls = append(answer.ToolCalls, ToolCallRecord{
				Name:       call.Function.Name,
				Arguments:  call.Function.Arguments,
				Result:     truncate(result.JSON, 2000),
				DurationMs: result.Duration.Milliseconds(),
			})

			messages = append(messages, Message{
				Role:       "tool",
				Name:       call.Function.Name,
				ToolCallID: call.ID,
				Content:    result.JSON,
			})
		}

		a.log.InfoContext(ctx, "итерация агентного цикла завершена",
			slog.String("director", req.Director.Name),
			slog.Int("iteration", iteration),
			slog.Int("tool_calls", len(completion.ToolCalls)))
	}

	// Предел итераций исчерпан. Отвечаем тем, что собрали, и говорим
	// об этом прямо: тихий обрыв выглядел бы как полноценный ответ.
	span.SetAttributes(attribute.Bool("bismar.agent.iteration_limit_hit", true))
	a.log.WarnContext(ctx, "агент исчерпал предел итераций",
		slog.String("director", req.Director.Name),
		slog.Int("limit", a.maxIteration))

	answer.Text = fmt.Sprintf(
		"Не удалось завершить анализ за %d итераций: модель продолжала "+
			"запрашивать инструменты. Ниже то, что удалось собрать.\n\n%s",
		a.maxIteration, summarizeCollected(answer))
	answer.History = messages
	return answer, nil
}

// summarizeCollected renders whatever the agent managed to gather before
// hitting the iteration limit.
func summarizeCollected(answer Answer) string {
	var parts []string
	if len(answer.Metrics) > 0 {
		lines := []string{"Полученные метрики:"}
		for _, m := range answer.Metrics {
			lines = append(lines, fmt.Sprintf("- %s = %s", m.Measure, m.Value))
		}
		parts = append(parts, strings.Join(lines, "\n"))
	}
	if len(answer.Knowledge) > 0 {
		lines := []string{"Найденные регламенты:"}
		for _, k := range answer.Knowledge {
			lines = append(lines, fmt.Sprintf("- %s, раздел «%s»", k.Document, k.Section))
		}
		parts = append(parts, strings.Join(lines, "\n"))
	}
	if len(parts) == 0 {
		return "Ни один инструмент не вернул данных."
	}
	return strings.Join(parts, "\n\n")
}

// ---------------------------------------------------------------------------
// LLM client
// ---------------------------------------------------------------------------

// Message is one message in the conversation.
type Message struct {
	Role       string     `json:"role"`
	Content    string     `json:"content,omitempty"`
	Name       string     `json:"name,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
}

// ToolCall is a function call requested by the model.
type ToolCall struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"`
	Function ToolCallFunction `json:"function"`
}

// ToolCallFunction carries the name and JSON arguments.
type ToolCallFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// ChatArgs is one chat completion request.
type ChatArgs struct {
	Messages []Message
	Tools    []ToolSchema
}

// Completion is the model's reply.
type Completion struct {
	Content      string
	ToolCalls    []ToolCall
	Model        string
	InputTokens  int64
	OutputTokens int64
	FinishReason string
}

// LLMClient talks to the OpenAI-compatible gateway.
//
// Only the gateway, never a model directly: that is what makes the
// backend (vLLM, an external provider, the deterministic stub) a
// configuration choice rather than a code change.
type LLMClient struct {
	baseURL string
	apiKey  string
	model   string
	http    *http.Client
	log     *slog.Logger
}

// NewLLMClient builds the client.
func NewLLMClient(baseURL, apiKey, model string, log *slog.Logger) *LLMClient {
	return &LLMClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		model:   model,
		// Таймаут большой: на GPU генерация ответа с несколькими
		// вызовами инструментов занимает десятки секунд, а шлюз
		// дополнительно делает ретраи по списку бэкендов.
		http: &http.Client{Timeout: 180 * time.Second},
		log:  log,
	}
}

type chatRequest struct {
	Model    string       `json:"model"`
	Messages []Message    `json:"messages"`
	Tools    []ToolSchema `json:"tools,omitempty"`
	// temperature 0: ответы агента должны быть воспроизводимыми.
	// Вариативность формулировок здесь не ценность, а источник
	// невоспроизводимых инцидентов.
	Temperature float64 `json:"temperature"`
	Stream      bool    `json:"stream"`
}

type chatResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		Message struct {
			Content   string     `json:"content"`
			ToolCalls []ToolCall `json:"tool_calls"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int64 `json:"prompt_tokens"`
		CompletionTokens int64 `json:"completion_tokens"`
	} `json:"usage"`
	Error any `json:"error"`
}

// Chat performs one completion.
//
// Each call is its own span with token counts: that is the requirement
// "every LLM call is a separate span in Tempo with tokens and latency",
// and it is also what makes cost attribution possible.
func (c *LLMClient) Chat(ctx context.Context, args ChatArgs) (Completion, error) {
	ctx, span := tracer.Start(ctx, "llm.chat",
		trace.WithAttributes(
			attribute.String("gen_ai.request.model", c.model),
			attribute.Int("gen_ai.request.tools", len(args.Tools)),
			attribute.Int("bismar.llm.messages", len(args.Messages)),
		))
	defer span.End()

	body := chatRequest{
		Model:       c.model,
		Messages:    args.Messages,
		Tools:       args.Tools,
		Temperature: 0,
		Stream:      false,
	}

	var response chatResponse
	if err := httpJSON(ctx, c.http, http.MethodPost, c.baseURL+"/v1/chat/completions",
		map[string]string{"Authorization": "Bearer " + c.apiKey}, body, &response); err != nil {
		span.SetStatus(codes.Error, err.Error())
		return Completion{}, err
	}

	if response.Error != nil {
		detail, _ := json.Marshal(response.Error)
		span.SetStatus(codes.Error, string(detail))
		return Completion{}, fmt.Errorf("шлюз вернул ошибку: %s", truncate(string(detail), 400))
	}
	if len(response.Choices) == 0 {
		span.SetStatus(codes.Error, "пустой список choices")
		return Completion{}, fmt.Errorf("шлюз вернул ответ без choices")
	}

	choice := response.Choices[0]
	completion := Completion{
		Content:      choice.Message.Content,
		ToolCalls:    choice.Message.ToolCalls,
		Model:        response.Model,
		InputTokens:  response.Usage.PromptTokens,
		OutputTokens: response.Usage.CompletionTokens,
		FinishReason: choice.FinishReason,
	}

	span.SetAttributes(
		attribute.String("gen_ai.response.model", completion.Model),
		attribute.String("gen_ai.response.finish_reason", completion.FinishReason),
		attribute.Int64("gen_ai.usage.input_tokens", completion.InputTokens),
		attribute.Int64("gen_ai.usage.output_tokens", completion.OutputTokens),
		attribute.Int("gen_ai.response.tool_calls", len(completion.ToolCalls)),
	)

	return completion, nil
}

// Ping is used as a readiness check.
//
// /health/liveliness, not /health: the latter probes every configured
// backend, and with the gpu profile absent it reports failure for vLLM —
// which would make the service look unhealthy when it is fully usable
// through the stub.
func (c *LLMClient) Ping(ctx context.Context) error {
	if err := httpJSON(ctx, c.http, http.MethodGet,
		c.baseURL+"/health/liveliness", nil, nil, nil); err != nil {
		return fmt.Errorf("llm-шлюз недоступен: %w", err)
	}
	return nil
}
