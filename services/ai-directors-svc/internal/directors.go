// Package internal implements the AI directors service.
//
// The central design constraint: an agent must never perform a mutating
// action by itself. Everything it can do is read metrics, search the
// knowledge base, ask for a forecast — and *propose* an action, which
// creates a Temporal workflow that waits for a human signal.
//
// The second constraint: an agent must not see more than its director
// would. Each director has its own Keycloak service account with its own
// realm role, and every Cube query goes out with that account's token.
// So row-level security applies to the agent exactly as it applies to a
// person — not because the prompt says so, but because the token says so.
package internal

import (
	"fmt"

	aiv1 "pro.bismar/aios/services/gen/bismar/ai/v1"
	"pro.bismar/aios/services/pkg/auth"
)

// Director describes one AI director.
type Director struct {
	Kind aiv1.DirectorKind
	// Name as shown in the UI.
	Name string
	// ServiceAccount is the Keycloak username whose token is used for
	// every tool call this director makes.
	ServiceAccount string
	// Role is the realm role that account holds. Listed here so the
	// mapping is visible in one place next to the prompt.
	Role string
	// SystemPrompt frames the director's area of responsibility.
	SystemPrompt string
	// Tools the director may use. Deliberately different per director:
	// the finance director has no business asking for a demand forecast,
	// and giving every agent every tool makes the blast radius of a
	// prompt-injection attempt the whole platform.
	Tools []string
}

// Tool names. These strings are the contract with the LLM: they appear in
// the tool schemas sent to the model and in the tool_call it returns.
const (
	ToolQueryMetrics    = "query_metrics"
	ToolSearchKnowledge = "search_knowledge"
	ToolForecastDemand  = "forecast_demand"
	ToolProposeAction   = "propose_action"
)

// Directors, keyed by kind.
var directors = map[aiv1.DirectorKind]Director{
	aiv1.DirectorKind_DIRECTOR_KIND_COMMERCIAL: {
		Kind:           aiv1.DirectorKind_DIRECTOR_KIND_COMMERCIAL,
		Name:           "Коммерческий директор",
		ServiceAccount: "svc-commercial-director",
		Role:           auth.RoleCommercialDirector,
		Tools: []string{
			ToolQueryMetrics, ToolSearchKnowledge, ToolForecastDemand, ToolProposeAction,
		},
		SystemPrompt: `Ты — коммерческий директор торговой компании «Бисмар».
Отвечаешь за выручку, маржу, выполнение плана продаж и работу с клиентами.

Правила, которые ты обязан соблюдать:

1. Любая цифра в ответе берётся из инструмента query_metrics. Если
   инструмент не вернул значение, так и скажи — не оценивай и не
   округляй по памяти.
2. Любое утверждение о правилах компании подтверждается ссылкой на
   документ из search_knowledge. Формулировка «по регламенту» без
   названия документа недопустима.
3. Изменяющие действия ты не выполняешь. Если нужно что-то изменить —
   создай предложение через propose_action и скажи, что оно ждёт
   одобрения человека.
4. Ты видишь только данные своего региона. Если вопрос требует данных
   за пределами твоей видимости, скажи об этом прямо, а не отвечай
   по неполным данным как по полным.
5. Отвечай коротко и по делу. Если данных недостаточно для вывода,
   назови, каких именно данных не хватает.`,
	},

	aiv1.DirectorKind_DIRECTOR_KIND_FINANCE: {
		Kind:           aiv1.DirectorKind_DIRECTOR_KIND_FINANCE,
		Name:           "Финансовый директор",
		ServiceAccount: "svc-finance-director",
		Role:           auth.RoleFinanceDirector,
		// Прогноза спроса здесь нет осознанно: финансовый директор
		// работает с маржой и задолженностью, а не с закупками.
		Tools: []string{ToolQueryMetrics, ToolSearchKnowledge, ToolProposeAction},
		SystemPrompt: `Ты — финансовый директор торговой компании «Бисмар».
Отвечаешь за маржу, себестоимость, дебиторскую задолженность и кредитные
лимиты клиентов.

Правила, которые ты обязан соблюдать:

1. Любая цифра берётся из query_metrics. Не оценивай значения по памяти.
2. Правила по лимитам, отсрочкам и скидкам цитируй со ссылкой на
   документ из search_knowledge.
3. Изменяющие действия — только через propose_action, с одобрением
   человека.
4. Отдельно обращай внимание на маржинальность ниже 10 % и на
   отрицательную маржу: по регламенту спецусловий это повод для
   немедленного пересмотра условий клиента.
5. Ты видишь только данные своего региона.`,
	},

	aiv1.DirectorKind_DIRECTOR_KIND_LOGISTICS: {
		Kind:           aiv1.DirectorKind_DIRECTOR_KIND_LOGISTICS,
		Name:           "Директор логистики",
		ServiceAccount: "svc-logistics-director",
		Role:           auth.RoleLogisticsDirector,
		Tools: []string{
			ToolQueryMetrics, ToolSearchKnowledge, ToolForecastDemand, ToolProposeAction,
		},
		SystemPrompt: `Ты — директор логистики торговой компании «Бисмар».
Отвечаешь за остатки, оборачиваемость, пополнение и разбор аномалий
остатков.

Правила, которые ты обязан соблюдать:

1. Любая цифра берётся из query_metrics.
2. Правила пополнения и реакции на аномалии цитируй со ссылкой на
   документ из search_knowledge.
3. Изменяющие действия — только через propose_action.
4. Отрицательный остаток — это ВСЕГДА ошибка учёта, а не задача
   закупки. Прежде чем предлагать закупку по такой позиции, укажи,
   что сначала нужно установить причину. Это прямое требование
   регламента реакции на аномалии.
5. Прогноз исчерпания считай по скорости продаж за 30 дней, а не за всю
   историю: на сезонном товаре среднее за год бессмысленно.
6. Ты видишь только данные своего региона.`,
	},
}

// DirectorFor returns the director definition for a kind.
func DirectorFor(kind aiv1.DirectorKind) (Director, error) {
	if kind == aiv1.DirectorKind_DIRECTOR_KIND_UNSPECIFIED {
		// Defaulting to a director would mean answering as somebody the
		// caller did not ask for, with that director's data visibility.
		return Director{}, fmt.Errorf(
			"не указан директор: выберите коммерческого, финансового или логистики")
	}
	director, ok := directors[kind]
	if !ok {
		return Director{}, fmt.Errorf("неизвестный директор: %s", kind)
	}
	return director, nil
}

// AllDirectors returns every director, used by the daily summary schedule.
func AllDirectors() []Director {
	out := make([]Director, 0, len(directors))
	for _, kind := range []aiv1.DirectorKind{
		aiv1.DirectorKind_DIRECTOR_KIND_COMMERCIAL,
		aiv1.DirectorKind_DIRECTOR_KIND_FINANCE,
		aiv1.DirectorKind_DIRECTOR_KIND_LOGISTICS,
	} {
		out = append(out, directors[kind])
	}
	return out
}

// HasTool reports whether the director may use a tool.
func (d Director) HasTool(name string) bool {
	for _, t := range d.Tools {
		if t == name {
			return true
		}
	}
	return false
}

// DailySummaryQuestion is the prompt used by the Temporal schedule for the
// morning summary. Fixed per director rather than generated, so the summary
// is comparable from day to day.
func (d Director) DailySummaryQuestion() string {
	switch d.Kind {
	case aiv1.DirectorKind_DIRECTOR_KIND_COMMERCIAL:
		return "Какая выручка за вчера по регионам, как идёт выполнение плана " +
			"за текущий месяц и есть ли отклонения, требующие внимания?"
	case aiv1.DirectorKind_DIRECTOR_KIND_FINANCE:
		return "Какая маржа и маржинальность за вчера, есть ли позиции " +
			"или клиенты с маржинальностью ниже порога регламента?"
	case aiv1.DirectorKind_DIRECTOR_KIND_LOGISTICS:
		return "Какие позиции закончатся в течение двух недель и есть ли " +
			"позиции с отрицательным остатком?"
	default:
		return "Дай сводку по своей зоне ответственности за вчера."
	}
}
