package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	aiv1 "pro.bismar/aios/services/gen/bismar/ai/v1"
)

// Workflow, activity and schedule names for the morning summary.
const (
	WorkflowTypeDailySummary = "DailyDirectorSummary"
	ActivityGenerateSummary  = "GenerateDailySummary"
	ScheduleIDDailySummary   = "daily-director-summary"
)

// DailySummaryWorkflowInput selects which directors to summarise.
type DailySummaryWorkflowInput struct {
	// Directors as enum names. Empty means all three.
	Directors []string `json:"directors"`
}

// DailySummaryWorkflowResult reports what was produced.
type DailySummaryWorkflowResult struct {
	Generated []string `json:"generated"`
	Failed    []string `json:"failed"`
}

// DailyDirectorSummary builds the morning summary for every director.
//
// Each director is a separate activity, and one failure does not stop the
// others: a summary is a daily report, and "the finance director got
// nothing because the logistics query timed out" is a worse outcome than
// two reports out of three.
func DailyDirectorSummary(
	ctx workflow.Context,
	in DailySummaryWorkflowInput,
) (DailySummaryWorkflowResult, error) {
	log := workflow.GetLogger(ctx)

	directors := in.Directors
	if len(directors) == 0 {
		for _, d := range AllDirectors() {
			directors = append(directors, d.Kind.String())
		}
	}

	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		// Агентный цикл делает несколько вызовов модели, каждый из
		// которых на GPU занимает десятки секунд.
		StartToCloseTimeout: 10 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    5 * time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    time.Minute,
			// Три попытки: если модель недоступна четверть часа,
			// сводка всё равно опоздала, и смысла долбиться нет.
			MaximumAttempts: 3,
		},
	})

	result := DailySummaryWorkflowResult{}
	futures := make(map[string]workflow.Future, len(directors))
	for _, director := range directors {
		futures[director] = workflow.ExecuteActivity(activityCtx,
			ActivityGenerateSummary, director)
	}

	// Директора считаются параллельно: три последовательных агентных
	// цикла — это три раза по минуте там, где достаточно одной.
	for director, future := range futures {
		if err := future.Get(ctx, nil); err != nil {
			log.Error("сводка не сформирована",
				"director", director, "error", err)
			result.Failed = append(result.Failed, director)
			continue
		}
		result.Generated = append(result.Generated, director)
	}

	if len(result.Generated) == 0 {
		// Полный провал — это ошибка workflow: Temporal покажет её
		// в расписании, и видно будет, что сводок не было вовсе.
		return result, fmt.Errorf("ни одна сводка не сформирована")
	}
	return result, nil
}

// GenerateDailySummary runs the agent for one director and stores the result.
func (a *Activities) GenerateDailySummary(ctx context.Context, directorName string) error {
	value, ok := aiv1.DirectorKind_value[directorName]
	if !ok {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("неизвестный директор %q", directorName),
			"UnknownDirector", nil)
	}
	kind := aiv1.DirectorKind(value)

	director, err := DirectorFor(kind)
	if err != nil {
		return temporal.NewNonRetryableApplicationError(
			err.Error(), "UnknownDirector", nil)
	}

	if a.agent == nil {
		return temporal.NewNonRetryableApplicationError(
			"агент не сконфигурирован в этом процессе", "NoAgent", nil)
	}

	answer, err := a.agent.Run(ctx, AnswerRequest{
		Director: director,
		Question: director.DailySummaryQuestion(),
	})
	if err != nil {
		return fmt.Errorf("сводка для %s: %w", director.Name, err)
	}

	metrics, err := json.Marshal(answer.Metrics)
	if err != nil {
		return fmt.Errorf("сериализация метрик сводки: %w", err)
	}

	// Одна сводка на директора в сутки: повторный запуск расписания
	// (или ручной прогон) перезаписывает её, а не копит дубли, по
	// которым потом не понять, какая была утренней.
	const upsert = `
		INSERT INTO agent_daily_summary
			(summary_date, director, summary, metrics, input_tokens, output_tokens, model)
		VALUES (current_date, $1, $2, $3::jsonb, $4, $5, $6)
		ON CONFLICT (summary_date, director) DO UPDATE
		SET summary = excluded.summary,
		    metrics = excluded.metrics,
		    input_tokens = excluded.input_tokens,
		    output_tokens = excluded.output_tokens,
		    model = excluded.model,
		    generated_at = now()`

	if _, err := a.pool.Exec(ctx, upsert,
		directorName, answer.Text, string(metrics),
		answer.InputTokens, answer.OutputTokens, answer.Model,
	); err != nil {
		return fmt.Errorf("сохранение сводки для %s: %w", director.Name, err)
	}

	a.log.InfoContext(ctx, "сводка сформирована",
		slog.String("director", director.Name),
		slog.Int("metrics", len(answer.Metrics)),
		slog.Int64("input_tokens", answer.InputTokens),
		slog.Int64("output_tokens", answer.OutputTokens))
	return nil
}
