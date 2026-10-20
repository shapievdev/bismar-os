package internal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"pro.bismar/aios/services/pkg/pg"
)

// errAlreadyExecuted aborts the transaction without reporting a failure:
// Temporal activities are at-least-once, so a second run of a successful
// activity is expected, not exceptional.
var errAlreadyExecuted = errors.New("действие уже выполнено")

// Activity names, pinned so renaming the Go function cannot orphan
// in-flight workflows.
const (
	ActivityExecuteApprovedAction = "ExecuteApprovedAction"
	ActivityMarkProposalStatus    = "MarkProposalStatus"
)

// ProposalApprovalTimeout bounds how long a proposal may wait.
//
// A proposal nobody looked at in three days is not pending, it is
// forgotten. Expiring it keeps the pending list meaningful — the whole
// point of the list is that it is short enough to read.
const ProposalApprovalTimeout = 72 * time.Hour

// AgentProposalResult is the workflow's return value.
type AgentProposalResult struct {
	Status    string `json:"status"`
	DecidedBy string `json:"decided_by"`
	Failure   string `json:"failure"`
}

// AgentProposal waits for a human decision and only then executes.
//
// This workflow is the enforcement point for "an agent proposes, a human
// decides". The agent's tool starts it; nothing in it runs until a signal
// arrives. If the worker restarts, Temporal replays history and the
// workflow goes right back to waiting — which is why a human approval
// gate belongs in a durable workflow rather than in a timer or a queue.
func AgentProposal(ctx workflow.Context, in AgentProposalInput) (AgentProposalResult, error) {
	log := workflow.GetLogger(ctx)
	log.Info("предложение ожидает решения человека",
		"proposal_id", in.ProposalID,
		"action_type", in.ActionType)

	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    5,
		},
	})

	var decision ProposalDecision
	decided := false

	selector := workflow.NewSelector(ctx)
	selector.AddReceive(workflow.GetSignalChannel(ctx, SignalProposalDecision),
		func(channel workflow.ReceiveChannel, _ bool) {
			channel.Receive(ctx, &decision)
			decided = true
		})

	// Таймер и сигнал в одном селекторе: что придёт первым, то и решает.
	timer := workflow.NewTimer(ctx, ProposalApprovalTimeout)
	selector.AddFuture(timer, func(workflow.Future) {})

	selector.Select(ctx)

	if !decided {
		log.Info("предложение истекло без решения", "proposal_id", in.ProposalID)
		// Истечение — это отказ, а не ошибка: предложение не выполнено,
		// и статус об этом говорит честно.
		if err := workflow.ExecuteActivity(activityCtx, ActivityMarkProposalStatus,
			MarkStatusInput{
				ProposalID: in.ProposalID,
				Status:     ProposalRejected,
				Comment: fmt.Sprintf(
					"истёк срок ожидания решения (%s)", ProposalApprovalTimeout),
			}).Get(ctx, nil); err != nil {
			return AgentProposalResult{}, err
		}
		return AgentProposalResult{Status: ProposalRejected}, nil
	}

	if !decision.Approved {
		log.Info("предложение отклонено",
			"proposal_id", in.ProposalID, "by", decision.By)
		// Статус уже записан сервисом при приёме решения; активность
		// здесь не нужна, иначе она переписала бы комментарий человека.
		return AgentProposalResult{
			Status:    ProposalRejected,
			DecidedBy: decision.By,
		}, nil
	}

	log.Info("предложение одобрено, выполняю действие",
		"proposal_id", in.ProposalID, "by", decision.By)

	var failure string
	err := workflow.ExecuteActivity(activityCtx, ActivityExecuteApprovedAction,
		ExecuteActionInput{
			ProposalID: in.ProposalID,
			Director:   in.Director,
			ActionType: in.ActionType,
			Payload:    in.Payload,
			ApprovedBy: decision.By,
		}).Get(ctx, &failure)
	if err != nil {
		// Активность исчерпала ретраи. Записываем FAILED отдельной
		// активностью на disconnected-контексте: если workflow отменяют,
		// сам факт неудачи всё равно должен сохраниться, иначе
		// предложение навсегда останется в APPROVED без следов.
		cleanupCtx, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		cleanupCtx = workflow.WithActivityOptions(cleanupCtx, workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
		})
		if markErr := workflow.ExecuteActivity(cleanupCtx, ActivityMarkProposalStatus,
			MarkStatusInput{
				ProposalID: in.ProposalID,
				Status:     ProposalFailed,
				Comment:    "выполнение не удалось: " + err.Error(),
			}).Get(cleanupCtx, nil); markErr != nil {
			log.Error("не удалось записать статус FAILED",
				"proposal_id", in.ProposalID, "error", markErr)
		}
		return AgentProposalResult{
			Status:    ProposalFailed,
			DecidedBy: decision.By,
			Failure:   err.Error(),
		}, err
	}

	return AgentProposalResult{
		Status:    ProposalExecuted,
		DecidedBy: decision.By,
		Failure:   failure,
	}, nil
}

// ---------------------------------------------------------------------------
// Activities
// ---------------------------------------------------------------------------

// ExecuteActionInput is the approved action to carry out.
type ExecuteActionInput struct {
	ProposalID string `json:"proposal_id"`
	Director   string `json:"director"`
	ActionType string `json:"action_type"`
	Payload    string `json:"payload_json"`
	ApprovedBy string `json:"approved_by"`
}

// MarkStatusInput updates a proposal's terminal status.
type MarkStatusInput struct {
	ProposalID string `json:"proposal_id"`
	Status     string `json:"status"`
	Comment    string `json:"comment"`
}

// Activities carries the dependencies of the proposal and summary
// activities.
type Activities struct {
	pool      *pg.Pool
	proposals *ProposalStore
	// agent is used by the daily summary activity. The summary runs the
	// same agent loop a person would trigger, so what the schedule
	// writes at 07:00 is exactly what the UI shows on demand.
	agent *Agent
	log   *slog.Logger
}

// NewActivities builds the activity set.
func NewActivities(
	pool *pg.Pool,
	proposals *ProposalStore,
	agent *Agent,
	log *slog.Logger,
) *Activities {
	return &Activities{pool: pool, proposals: proposals, agent: agent, log: log}
}

// Known action types. An unknown type is rejected rather than ignored:
// silently accepting it would mark a proposal EXECUTED while nothing
// happened.
var knownActionTypes = map[string]string{
	"replenish_stock":       "пополнение остатка",
	"review_customer_terms": "пересмотр условий клиента",
	"review_stock":          "проверка остатка",
	"escalate_anomaly":      "эскалация аномалии",
}

// ExecuteApprovedAction records the approved action in the journal.
//
// What this does and does not do, stated plainly because the distinction
// matters: it writes an immutable row into agent_action_log and marks the
// proposal EXECUTED. It does not place a purchase order or change a
// customer's credit limit — the demo domain has no procurement or billing
// subsystem to call. The row is the real effect, and it is a real one:
// agent_action_log is in the CDC publication, so an approval travels
// Postgres → Debezium → Kafka → Iceberg exactly like any business table.
//
// The write and the status change share one transaction. Without that, a
// crash between them leaves either an action nobody approved or an
// approval with no action.
func (a *Activities) ExecuteApprovedAction(ctx context.Context, in ExecuteActionInput) (string, error) {
	if _, ok := knownActionTypes[in.ActionType]; !ok {
		// Не ретраим: повтор неизвестного типа даст тот же результат.
		return "", temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("неизвестный тип действия %q", in.ActionType),
			"UnknownActionType", nil)
	}

	payload := in.Payload
	if payload == "" {
		payload = "{}"
	}

	err := a.pool.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO agent_action_log
				(proposal_id, director, action_type, payload, approved_by)
			VALUES ($1, $2, $3, $4::jsonb, $5)`,
			in.ProposalID, in.Director, in.ActionType, payload, in.ApprovedBy,
		); err != nil {
			return fmt.Errorf("запись в журнал действий: %w", err)
		}

		tag, err := tx.Exec(ctx, `
			UPDATE agent_proposals SET status = $2
			WHERE proposal_id = $1 AND status = $3`,
			in.ProposalID, ProposalExecuted, ProposalApproved)
		if err != nil {
			return fmt.Errorf("отметка выполнения предложения: %w", err)
		}
		if tag.RowsAffected() == 0 {
			// Предложение не в APPROVED: либо активность уже
			// отработала (Temporal гарантирует at-least-once), либо
			// статус изменили извне. В первом случае повтор не нужен,
			// во втором — вреден.
			return errAlreadyExecuted
		}
		return nil
	})

	switch {
	case errors.Is(err, errAlreadyExecuted):
		a.log.InfoContext(ctx, "действие уже было выполнено, повтор пропущен",
			slog.String("proposal_id", in.ProposalID))
		return "", nil
	case err != nil:
		return "", err
	}

	a.log.InfoContext(ctx, "одобренное действие выполнено",
		slog.String("proposal_id", in.ProposalID),
		slog.String("action_type", in.ActionType),
		slog.String("approved_by", in.ApprovedBy))
	return "", nil
}

// MarkProposalStatus records a terminal status with a comment.
func (a *Activities) MarkProposalStatus(ctx context.Context, in MarkStatusInput) error {
	const update = `
		UPDATE agent_proposals
		SET status = $2,
		    comment = coalesce(nullif($3, ''), comment),
		    decided_at = coalesce(decided_at, now()),
		    decided_by = coalesce(decided_by, 'system')
		WHERE proposal_id = $1`

	tag, err := a.pool.Exec(ctx, update, in.ProposalID, in.Status, in.Comment)
	if err != nil {
		return fmt.Errorf("обновление статуса %s: %w", in.ProposalID, err)
	}
	if tag.RowsAffected() == 0 {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("предложение %s не найдено", in.ProposalID),
			"ProposalNotFound", nil)
	}
	return nil
}
