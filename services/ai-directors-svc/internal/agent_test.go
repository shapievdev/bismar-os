package internal

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	aiv1 "pro.bismar/aios/services/gen/bismar/ai/v1"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// fakeGateway replays a fixed list of completions, one per request, and
// records what it was sent.
type fakeGateway struct {
	replies  []chatResponse
	requests []chatRequest
	server   *httptest.Server
}

func newFakeGateway(t *testing.T, replies ...chatResponse) *fakeGateway {
	t.Helper()
	g := &fakeGateway{replies: replies}
	g.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req chatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("шлюз получил неразбираемый запрос: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		index := len(g.requests)
		g.requests = append(g.requests, req)

		reply := chatResponse{
			Model: "fake",
			Choices: []struct {
				Message struct {
					Content   string     `json:"content"`
					ToolCalls []ToolCall `json:"tool_calls"`
				} `json:"message"`
				FinishReason string `json:"finish_reason"`
			}{{}},
		}
		if index < len(g.replies) {
			reply = g.replies[index]
		} else if len(g.replies) > 0 {
			// Повторяем последний ответ: так тест предела итераций
			// не требует перечислять пять одинаковых реплик.
			reply = g.replies[len(g.replies)-1]
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(reply)
	}))
	t.Cleanup(g.server.Close)
	return g
}

// completion builds a reply with plain text.
func completion(content string) chatResponse {
	r := chatResponse{Model: "fake"}
	r.Usage.PromptTokens = 100
	r.Usage.CompletionTokens = 20
	r.Choices = append(r.Choices, struct {
		Message struct {
			Content   string     `json:"content"`
			ToolCalls []ToolCall `json:"tool_calls"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	}{})
	r.Choices[0].Message.Content = content
	r.Choices[0].FinishReason = "stop"
	return r
}

// toolCompletion builds a reply that requests one tool call.
func toolCompletion(id, name, arguments string) chatResponse {
	r := completion("")
	r.Choices[0].FinishReason = "tool_calls"
	r.Choices[0].Message.ToolCalls = []ToolCall{{
		ID:       id,
		Type:     "function",
		Function: ToolCallFunction{Name: name, Arguments: arguments},
	}}
	return r
}

func newTestAgent(t *testing.T, maxIterations int, replies ...chatResponse) (*Agent, *fakeGateway) {
	t.Helper()
	gateway := newFakeGateway(t, replies...)
	llm := NewLLMClient(gateway.server.URL, "test-key", "fake", testLogger())
	// Инструменты с нулевыми клиентами: тесты цикла намеренно вызывают
	// только запрещённые инструменты, которые отбиваются до обращения
	// к Cube или Qdrant.
	toolbox := NewToolbox(nil, nil, nil, nil, testLogger())
	return NewAgent(llm, toolbox, maxIterations, testLogger()), gateway
}

func commercialDirector(t *testing.T) Director {
	t.Helper()
	director, err := DirectorFor(aiv1.DirectorKind_DIRECTOR_KIND_COMMERCIAL)
	if err != nil {
		t.Fatalf("директор не найден: %v", err)
	}
	return director
}

func TestAgentAnswersWithoutTools(t *testing.T) {
	agent, gateway := newTestAgent(t, 5, completion("Выручка за вчера — 1 200 000 ₽."))

	answer, err := agent.Run(context.Background(), AnswerRequest{
		Director: commercialDirector(t),
		Question: "Какая выручка за вчера?",
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if !strings.Contains(answer.Text, "1 200 000") {
		t.Errorf("ответ не содержит текст модели: %q", answer.Text)
	}
	if answer.InputTokens != 100 || answer.OutputTokens != 20 {
		t.Errorf("токены не учтены: in=%d out=%d", answer.InputTokens, answer.OutputTokens)
	}
	if len(gateway.requests) != 1 {
		t.Fatalf("ожидался один вызов шлюза, было %d", len(gateway.requests))
	}

	// Системный промпт директора должен уходить в модель первым
	// сообщением: без него агент отвечает как произвольный ассистент.
	first := gateway.requests[0].Messages[0]
	if first.Role != "system" || !strings.Contains(first.Content, "коммерческий директор") {
		t.Errorf("первым сообщением должен быть системный промпт директора, получено %+v", first)
	}
	// Температура 0 — требование воспроизводимости.
	if gateway.requests[0].Temperature != 0 {
		t.Errorf("температура должна быть 0, получено %v", gateway.requests[0].Temperature)
	}
	if gateway.requests[0].Stream {
		t.Error("агент не должен запрашивать стриминг")
	}
}

func TestAgentSendsOnlyDirectorsTools(t *testing.T) {
	agent, gateway := newTestAgent(t, 5, completion("готово"))

	finance, err := DirectorFor(aiv1.DirectorKind_DIRECTOR_KIND_FINANCE)
	if err != nil {
		t.Fatalf("директор не найден: %v", err)
	}
	if _, err := agent.Run(context.Background(), AnswerRequest{
		Director: finance,
		Question: "Какая маржа?",
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	names := make([]string, 0, 4)
	for _, schema := range gateway.requests[0].Tools {
		names = append(names, schema.Function.Name)
	}
	if len(names) != 3 {
		t.Fatalf("финансовому директору должно уйти 3 инструмента, ушло %v", names)
	}
	for _, name := range names {
		// Прогноз спроса финансовому директору не положен: он не
		// занимается закупками.
		if name == ToolForecastDemand {
			t.Errorf("финансовому директору ушёл инструмент %s", name)
		}
	}
}

func TestAgentRejectsToolNotGrantedToDirector(t *testing.T) {
	// Модель просит инструмент, которого у директора нет — так выглядела
	// бы успешная prompt-injection. Агент обязан отбить вызов и
	// продолжить работу, а не выполнить его.
	agent, _ := newTestAgent(t, 5,
		toolCompletion("call-1", ToolForecastDemand, `{"sku":"SKU-000001"}`),
		completion("Прогноз недоступен."),
	)

	finance, err := DirectorFor(aiv1.DirectorKind_DIRECTOR_KIND_FINANCE)
	if err != nil {
		t.Fatalf("директор не найден: %v", err)
	}

	answer, err := agent.Run(context.Background(), AnswerRequest{
		Director: finance,
		Question: "Сколько продадим SKU-000001?",
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if len(answer.ToolCalls) != 1 {
		t.Fatalf("ожидалась одна запись о вызове, получено %d", len(answer.ToolCalls))
	}
	if !strings.Contains(answer.ToolCalls[0].Result, "не доступен директору") {
		t.Errorf("вызов должен быть отклонён, результат: %s", answer.ToolCalls[0].Result)
	}
	if answer.Text != "Прогноз недоступен." {
		t.Errorf("агент не продолжил работу после отказа: %q", answer.Text)
	}
}

func TestAgentToolMessagesFollowAssistantCall(t *testing.T) {
	// OpenAI-совместимый протокол требует, чтобы каждому сообщению роли
	// tool предшествовал assistant с тем же tool_call_id. Нарушение
	// принимается заглушкой, но ломает реальные бэкенды.
	agent, gateway := newTestAgent(t, 5,
		toolCompletion("call-7", ToolForecastDemand, `{}`),
		completion("готово"),
	)

	finance, _ := DirectorFor(aiv1.DirectorKind_DIRECTOR_KIND_FINANCE)
	if _, err := agent.Run(context.Background(), AnswerRequest{
		Director: finance,
		Question: "вопрос",
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if len(gateway.requests) != 2 {
		t.Fatalf("ожидалось два вызова шлюза, было %d", len(gateway.requests))
	}
	messages := gateway.requests[1].Messages
	var toolIndex = -1
	for i, m := range messages {
		if m.Role == "tool" {
			toolIndex = i
		}
	}
	if toolIndex <= 0 {
		t.Fatalf("во втором запросе нет сообщения роли tool: %+v", messages)
	}
	previous := messages[toolIndex-1]
	if previous.Role != "assistant" || len(previous.ToolCalls) == 0 {
		t.Fatalf("перед tool-сообщением должен идти assistant с tool_calls, получено %+v", previous)
	}
	if previous.ToolCalls[0].ID != messages[toolIndex].ToolCallID {
		t.Errorf("tool_call_id не совпадает: %q и %q",
			previous.ToolCalls[0].ID, messages[toolIndex].ToolCallID)
	}
}

func TestAgentStopsAtIterationLimitAndSaysSo(t *testing.T) {
	// Модель всё время просит инструмент и никогда не отвечает текстом.
	agent, gateway := newTestAgent(t, 3,
		toolCompletion("call-x", ToolForecastDemand, `{}`),
	)

	finance, _ := DirectorFor(aiv1.DirectorKind_DIRECTOR_KIND_FINANCE)
	answer, err := agent.Run(context.Background(), AnswerRequest{
		Director: finance,
		Question: "вопрос",
	})
	if err != nil {
		t.Fatalf("предел итераций не должен давать ошибку: %v", err)
	}
	if len(gateway.requests) != 3 {
		t.Errorf("ожидалось 3 итерации, было %d", len(gateway.requests))
	}
	if !strings.Contains(answer.Text, "3 итераций") {
		t.Errorf("ответ должен прямо называть предел итераций: %q", answer.Text)
	}
}

func TestAgentReportsEmptyModelAnswer(t *testing.T) {
	agent, _ := newTestAgent(t, 5, completion("   "))

	answer, err := agent.Run(context.Background(), AnswerRequest{
		Director: commercialDirector(t),
		Question: "вопрос",
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	// Пустой ответ не должен выглядеть как успешный пустой ответ.
	if !strings.Contains(answer.Text, "пустой ответ") {
		t.Errorf("пустой ответ модели должен быть назван: %q", answer.Text)
	}
}

func TestAgentContinuesConversationHistory(t *testing.T) {
	agent, gateway := newTestAgent(t, 5, completion("второй ответ"))

	history := []Message{
		{Role: "system", Content: "системный промпт"},
		{Role: "user", Content: "первый вопрос"},
		{Role: "assistant", Content: "первый ответ"},
	}
	answer, err := agent.Run(context.Background(), AnswerRequest{
		Director: commercialDirector(t),
		Question: "второй вопрос",
		History:  history,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	sent := gateway.requests[0].Messages
	if len(sent) != 4 {
		t.Fatalf("ожидалось 4 сообщения (история + вопрос), получено %d", len(sent))
	}
	// Системный промпт не должен дублироваться при продолжении диалога.
	systemCount := 0
	for _, m := range sent {
		if m.Role == "system" {
			systemCount++
		}
	}
	if systemCount != 1 {
		t.Errorf("системный промпт продублирован %d раз", systemCount)
	}
	if len(answer.History) != 5 {
		t.Errorf("история должна вырасти до 5 сообщений, стало %d", len(answer.History))
	}
}

func TestAgentFailsLoudlyWhenGatewayIsDown(t *testing.T) {
	llm := NewLLMClient("http://127.0.0.1:1", "k", "fake", testLogger())
	agent := NewAgent(llm, NewToolbox(nil, nil, nil, nil, testLogger()), 3, testLogger())

	if _, err := agent.Run(context.Background(), AnswerRequest{
		Director: commercialDirector(t),
		Question: "вопрос",
	}); err == nil {
		t.Fatal("недоступный шлюз должен приводить к ошибке, а не к пустому ответу")
	}
}
