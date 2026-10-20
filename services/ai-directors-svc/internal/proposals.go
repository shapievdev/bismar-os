package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/client"

	aiv1 "pro.bismar/aios/services/gen/bismar/ai/v1"
	"pro.bismar/aios/services/pkg/pg"
)

// Proposal statuses, mirroring the CHECK constraint in the migration.
const (
	ProposalAwaitingApproval = "AWAITING_APPROVAL"
	ProposalApproved         = "APPROVED"
	ProposalRejected         = "REJECTED"
	ProposalExecuted         = "EXECUTED"
	ProposalFailed           = "FAILED"
)

// Workflow and signal names shared with the Temporal worker.
const (
	WorkflowTypeAgentProposal = "AgentProposal"
	SignalProposalDecision    = "proposal-decision"
)

// ErrProposalNotFound means the id is unknown.
var ErrProposalNotFound = errors.New("предложение не найдено")

// Proposal is an agent's suggestion awaiting a human decision.
type Proposal struct {
	ID          string
	Director    aiv1.DirectorKind
	ActionType  string
	Title       string
	Rationale   string
	PayloadJSON string
	Status      string
	WorkflowID  string
	CreatedAt   time.Time
	DecidedAt   *time.Time
	DecidedBy   string
	Comment     string
}

// CreateProposalInput is what the propose_action tool supplies.
type CreateProposalInput struct {
	Director   Director
	ActionType string
	Title      string
	Rationale  string
	Payload    map[string]any
}

// ProposalStore persists proposals and starts the approval workflow.
//
// The whole point of this type: an agent's suggestion becomes a row in
// the database AND a Temporal workflow that is waiting for a signal.
// Nothing happens until a human sends that signal. The agent cannot
// skip this path — propose_action is its only mutating tool, and all it
// does is create something that waits.
type ProposalStore struct {
	pool      *pg.Pool
	temporal  client.Client
	taskQueue string
	log       *slog.Logger
}

// NewProposalStore builds the store.
func NewProposalStore(
	pool *pg.Pool,
	temporalClient client.Client,
	taskQueue string,
	log *slog.Logger,
) *ProposalStore {
	return &ProposalStore{
		pool:      pool,
		temporal:  temporalClient,
		taskQueue: taskQueue,
		log:       log,
	}
}

// AgentProposalInput is the workflow argument.
type AgentProposalInput struct {
	ProposalID string `json:"proposal_id"`
	Director   string `json:"director"`
	ActionType string `json:"action_type"`
	Title      string `json:"title"`
	Payload    string `json:"payload_json"`
}

// ProposalDecision is the human decision signal.
type ProposalDecision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
	Comment  string `json:"comment"`
}

// Create stores a proposal and starts the workflow that waits for a human.
//
// Order of operations: the row is committed first, then the workflow
// starts. If starting the workflow fails, the proposal exists in
// AWAITING_APPROVAL with no workflow — visible, diagnosable, and the
// human can still reject it. The reverse order would leave a workflow
// waiting on a proposal nobody can see.
func (s *ProposalStore) Create(ctx context.Context, in CreateProposalInput) (Proposal, error) {
	payloadJSON := "{}"
	if len(in.Payload) > 0 {
		data, err := json.Marshal(in.Payload)
		if err != nil {
			return Proposal{}, fmt.Errorf("сериализация payload предложения: %w", err)
		}
		payloadJSON = string(data)
	}

	proposal := Proposal{
		ID:          "PRP-" + uuid.NewString(),
		Director:    in.Director.Kind,
		ActionType:  in.ActionType,
		Title:       in.Title,
		Rationale:   in.Rationale,
		PayloadJSON: payloadJSON,
		Status:      ProposalAwaitingApproval,
	}
	proposal.WorkflowID = "proposal-" + proposal.ID

	const insert = `
		INSERT INTO agent_proposals
			(proposal_id, director, action_type, title, rationale,
			 payload, status, workflow_id)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8)
		RETURNING created_at`

	if err := s.pool.QueryRow(ctx, insert,
		proposal.ID, in.Director.Kind.String(), proposal.ActionType,
		proposal.Title, proposal.Rationale, proposal.PayloadJSON,
		proposal.Status, proposal.WorkflowID,
	).Scan(&proposal.CreatedAt); err != nil {
		return Proposal{}, fmt.Errorf("сохранение предложения: %w", err)
	}

	_, err := s.temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        proposal.WorkflowID,
		TaskQueue: s.taskQueue,
		// Предложение может ждать решения долго: директор может
		// вернуться к нему на следующий день.
		WorkflowRunTimeout:  7 * 24 * time.Hour,
		WorkflowTaskTimeout: 10 * time.Second,
	}, WorkflowTypeAgentProposal, AgentProposalInput{
		ProposalID: proposal.ID,
		Director:   in.Director.Kind.String(),
		ActionType: proposal.ActionType,
		Title:      proposal.Title,
		Payload:    payloadJSON,
	})
	if err != nil {
		s.log.ErrorContext(ctx,
			"предложение сохранено, но workflow одобрения не запустился",
			slog.String("proposal_id", proposal.ID), slog.Any("error", err))
		// Не возвращаем ошибку: предложение существует и видно человеку,
		// а это главное. Отсутствие workflow означает лишь, что
		// автоматическое выполнение после одобрения не произойдёт —
		// и об этом будет видно по пустому workflow_id.
		proposal.WorkflowID = ""
		if _, updErr := s.pool.Exec(ctx,
			`UPDATE agent_proposals SET workflow_id = NULL WHERE proposal_id = $1`,
			proposal.ID); updErr != nil {
			s.log.ErrorContext(ctx, "не удалось сбросить workflow_id",
				slog.Any("error", updErr))
		}
	}

	s.log.InfoContext(ctx, "создано предложение, ожидающее одобрения",
		slog.String("proposal_id", proposal.ID),
		slog.String("director", in.Director.Name),
		slog.String("action_type", proposal.ActionType))

	return proposal, nil
}

// List returns proposals, optionally filtered.
func (s *ProposalStore) List(
	ctx context.Context,
	director aiv1.DirectorKind,
	status string,
	limit int,
) ([]Proposal, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}

	const query = `
		SELECT proposal_id, director, action_type, title, rationale,
		       payload::text, status, coalesce(workflow_id, ''),
		       created_at, decided_at, coalesce(decided_by, ''),
		       coalesce(comment, '')
		FROM agent_proposals
		WHERE ($1 = '' OR director = $1)
		  AND ($2 = '' OR status = $2)
		ORDER BY created_at DESC
		LIMIT $3`

	directorFilter := ""
	if director != aiv1.DirectorKind_DIRECTOR_KIND_UNSPECIFIED {
		directorFilter = director.String()
	}

	rows, err := s.pool.Query(ctx, query, directorFilter, status, limit)
	if err != nil {
		return nil, fmt.Errorf("чтение предложений: %w", err)
	}
	defer rows.Close()

	out := make([]Proposal, 0, limit)
	for rows.Next() {
		var p Proposal
		var directorName string
		if err := rows.Scan(&p.ID, &directorName, &p.ActionType, &p.Title,
			&p.Rationale, &p.PayloadJSON, &p.Status, &p.WorkflowID,
			&p.CreatedAt, &p.DecidedAt, &p.DecidedBy, &p.Comment); err != nil {
			return nil, fmt.Errorf("разбор предложения: %w", err)
		}
		p.Director = aiv1.DirectorKind(aiv1.DirectorKind_value[directorName])
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("перебор предложений: %w", err)
	}
	return out, nil
}

// Get reads one proposal.
func (s *ProposalStore) Get(ctx context.Context, id string) (Proposal, error) {
	const query = `
		SELECT proposal_id, director, action_type, title, rationale,
		       payload::text, status, coalesce(workflow_id, ''),
		       created_at, decided_at, coalesce(decided_by, ''),
		       coalesce(comment, '')
		FROM agent_proposals
		WHERE proposal_id = $1`

	var p Proposal
	var directorName string
	err := s.pool.QueryRow(ctx, query, id).Scan(
		&p.ID, &directorName, &p.ActionType, &p.Title, &p.Rationale,
		&p.PayloadJSON, &p.Status, &p.WorkflowID, &p.CreatedAt,
		&p.DecidedAt, &p.DecidedBy, &p.Comment)
	if errors.Is(err, pgx.ErrNoRows) {
		return Proposal{}, fmt.Errorf("%w: %s", ErrProposalNotFound, id)
	}
	if err != nil {
		return Proposal{}, fmt.Errorf("чтение предложения %s: %w", id, err)
	}
	p.Director = aiv1.DirectorKind(aiv1.DirectorKind_value[directorName])
	return p, nil
}

// Decide records a human decision and signals the waiting workflow.
func (s *ProposalStore) Decide(
	ctx context.Context,
	id string,
	approved bool,
	decidedBy, comment string,
) (Proposal, error) {
	existing, err := s.Get(ctx, id)
	if err != nil {
		return Proposal{}, err
	}

	// Повторное решение по уже решённому предложению не меняет его:
	// иначе второй клик в интерфейсе отправил бы второй сигнал
	// в завершённый workflow и записал бы другое решение.
	if existing.Status != ProposalAwaitingApproval {
		s.log.InfoContext(ctx, "предложение уже решено, повторное решение игнорируется",
			slog.String("proposal_id", id),
			slog.String("status", existing.Status))
		return existing, nil
	}

	status := ProposalRejected
	if approved {
		status = ProposalApproved
	}

	const update = `
		UPDATE agent_proposals
		SET status = $2, decided_at = now(), decided_by = $3, comment = $4
		WHERE proposal_id = $1 AND status = $5
		RETURNING decided_at`

	var decidedAt time.Time
	if err := s.pool.QueryRow(ctx, update,
		id, status, decidedBy, comment, ProposalAwaitingApproval,
	).Scan(&decidedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Кто-то решил его между Get и UPDATE: возвращаем актуальное
			// состояние, а не ошибку.
			return s.Get(ctx, id)
		}
		return Proposal{}, fmt.Errorf("запись решения по %s: %w", id, err)
	}

	existing.Status = status
	existing.DecidedAt = &decidedAt
	existing.DecidedBy = decidedBy
	existing.Comment = comment

	if existing.WorkflowID != "" {
		if err := s.temporal.SignalWorkflow(ctx, existing.WorkflowID, "",
			SignalProposalDecision, ProposalDecision{
				Approved: approved,
				By:       decidedBy,
				Comment:  comment,
			}); err != nil {
			// Решение уже записано в БД, поэтому ошибку сигнала
			// сообщаем, но состояние не откатываем: откат привёл бы
			// к тому, что человек нажал «Одобрить», а предложение
			// снова ждёт одобрения.
			s.log.ErrorContext(ctx, "решение записано, но сигнал в workflow не ушёл",
				slog.String("proposal_id", id),
				slog.String("workflow_id", existing.WorkflowID),
				slog.Any("error", err))
			return existing, fmt.Errorf(
				"решение по %s записано, но workflow %s не получил сигнал: %w",
				id, existing.WorkflowID, err)
		}
	}

	s.log.InfoContext(ctx, "решение по предложению принято",
		slog.String("proposal_id", id),
		slog.Bool("approved", approved),
		slog.String("by", decidedBy))

	return existing, nil
}

// MarkExecuted is called by the Temporal activity after the approved
// action actually ran.
func (s *ProposalStore) MarkExecuted(ctx context.Context, id string, failure string) error {
	status := ProposalExecuted
	if failure != "" {
		status = ProposalFailed
	}

	const update = `
		UPDATE agent_proposals
		SET status = $2, comment = coalesce(nullif($3, ''), comment)
		WHERE proposal_id = $1`

	tag, err := s.pool.Exec(ctx, update, id, status, failure)
	if err != nil {
		return fmt.Errorf("отметка выполнения %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrProposalNotFound, id)
	}
	return nil
}

// Ping is used as a readiness check.
func (s *ProposalStore) Ping(ctx context.Context) error {
	var one int
	if err := s.pool.QueryRow(ctx,
		"SELECT 1 FROM agent_proposals LIMIT 1").Scan(&one); err != nil &&
		!errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("таблица agent_proposals недоступна: %w", err)
	}
	return nil
}
