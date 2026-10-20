package internal

import (
	"strings"
	"testing"

	aiv1 "pro.bismar/aios/services/gen/bismar/ai/v1"
)

func TestDirectorForRejectsUnspecified(t *testing.T) {
	// Подстановка директора по умолчанию означала бы ответ от имени
	// того, кого не спрашивали, и с его видимостью данных.
	if _, err := DirectorFor(aiv1.DirectorKind_DIRECTOR_KIND_UNSPECIFIED); err == nil {
		t.Fatal("неуказанный директор должен быть ошибкой")
	}
	if _, err := DirectorFor(aiv1.DirectorKind(99)); err == nil {
		t.Fatal("неизвестный директор должен быть ошибкой")
	}
}

func TestEveryDirectorHasDistinctServiceAccount(t *testing.T) {
	seen := map[string]string{}
	for _, d := range AllDirectors() {
		if d.ServiceAccount == "" {
			t.Errorf("%s: нет сервисной учётки", d.Name)
		}
		if other, ok := seen[d.ServiceAccount]; ok {
			// Общая учётка у двух директоров сводит row-level
			// security на нет: оба видели бы одни и те же строки.
			t.Errorf("учётка %s используется и для %s, и для %s",
				d.ServiceAccount, other, d.Name)
		}
		seen[d.ServiceAccount] = d.Name

		if d.Role == "" {
			t.Errorf("%s: нет realm-роли", d.Name)
		}
		if !d.HasTool(ToolProposeAction) {
			t.Errorf("%s: без propose_action директор не может ничего предложить", d.Name)
		}
		if !d.HasTool(ToolQueryMetrics) || !d.HasTool(ToolSearchKnowledge) {
			t.Errorf("%s: нужны и метрики, и база знаний", d.Name)
		}
		if d.HasTool("drop_everything") {
			t.Errorf("%s: разрешён несуществующий инструмент", d.Name)
		}
	}
	if len(seen) != 3 {
		t.Fatalf("ожидалось 3 директора, получено %d", len(seen))
	}
}

func TestSystemPromptsForbidDirectAction(t *testing.T) {
	for _, d := range AllDirectors() {
		if !strings.Contains(d.SystemPrompt, "propose_action") {
			t.Errorf("%s: промпт не называет propose_action единственным путём изменений", d.Name)
		}
		if !strings.Contains(d.SystemPrompt, "query_metrics") {
			t.Errorf("%s: промпт не требует брать цифры из query_metrics", d.Name)
		}
		if d.DailySummaryQuestion() == "" {
			t.Errorf("%s: нет вопроса для ежедневной сводки", d.Name)
		}
	}
}

func TestStatusMappingMatchesProtoEnum(t *testing.T) {
	if err := assertStatusMapping(); err != nil {
		t.Fatalf("статусы БД и enum разошлись: %v", err)
	}

	for _, status := range []string{
		ProposalAwaitingApproval, ProposalApproved, ProposalRejected,
		ProposalExecuted, ProposalFailed,
	} {
		if got := statusFromProto(statusToProto(status)); got != status {
			t.Errorf("статус %q не выживает круговое преобразование: %q", status, got)
		}
	}

	if statusFromProto(aiv1.ProposalStatus_PROPOSAL_STATUS_UNSPECIFIED) != "" {
		t.Error("UNSPECIFIED должен означать «без фильтра», то есть пустую строку")
	}
}

func TestKnownActionTypesCoverProposeActionSchema(t *testing.T) {
	// Схема инструмента перечисляет типы действий в описании, а
	// активность проверяет их по карте. Расхождение означало бы, что
	// модель предлагает действие, которое после одобрения невозможно
	// выполнить.
	schemas := NewToolbox(nil, nil, nil, nil, testLogger()).
		Schemas(commercialDirector(t))

	var description string
	for _, s := range schemas {
		if s.Function.Name == ToolProposeAction {
			properties, ok := s.Function.Parameters["properties"].(map[string]any)
			if !ok {
				t.Fatal("в схеме propose_action нет properties")
			}
			actionType, ok := properties["action_type"].(map[string]any)
			if !ok {
				t.Fatal("в схеме propose_action нет action_type")
			}
			description, _ = actionType["description"].(string)
		}
	}
	if description == "" {
		t.Fatal("описание action_type не найдено")
	}
	for actionType := range knownActionTypes {
		if !strings.Contains(description, actionType) {
			t.Errorf("тип %q известен активности, но не назван модели", actionType)
		}
	}
}
