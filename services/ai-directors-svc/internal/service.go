package internal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	connect "connectrpc.com/connect/v2"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	aiv1 "pro.bismar/aios/services/gen/bismar/ai/v1"
	"pro.bismar/aios/services/pkg/auth"
	"pro.bismar/aios/services/pkg/cache"
)

// Service implements bismar.ai.v1.AiDirectorService.
type Service struct {
	agent     *Agent
	proposals *ProposalStore
	// conversations keeps multi-turn history in Valkey. Losing it means
	// the next question starts a new conversation — degraded, not broken,
	// which is why a cache is the right store for it.
	conversations *cache.Cache
	log           *slog.Logger
}

// NewService builds the handler.
//
// It returns an error so the status-mapping check runs at startup: a
// proposal whose status cannot be expressed in the proto would be
// returned to the client as UNSPECIFIED, which reads as "no decision yet"
// for a proposal that was in fact executed.
func NewService(
	agent *Agent,
	proposals *ProposalStore,
	conversations *cache.Cache,
	log *slog.Logger,
) (*Service, error) {
	if err := assertStatusMapping(); err != nil {
		return nil, err
	}
	return &Service{
		agent:         agent,
		proposals:     proposals,
		conversations: conversations,
		log:           log,
	}, nil
}

// Roles that may talk to a director.
//
// A sales manager can ask the commercial director a question; which rows
// the answer contains is decided by Cube's row-level security, not here.
var askRoles = []string{
	auth.RoleCEO,
	auth.RoleCommercialDirector,
	auth.RoleFinanceDirector,
	auth.RoleLogisticsDirector,
	auth.RoleSalesManager,
	auth.RoleAnalyst,
}

// Roles that may approve or reject a proposal.
//
// Deliberately narrower than askRoles: the whole value of the
// human-in-the-loop step disappears if anyone who can ask a question can
// also approve what the agent proposed.
var decideRoles = []string{
	auth.RoleCEO,
	auth.RoleCommercialDirector,
	auth.RoleFinanceDirector,
	auth.RoleLogisticsDirector,
}

func conversationKey(id string) string { return "ai:conversation:" + id }

// Ask runs the agent loop for one question.
func (s *Service) Ask(
	ctx context.Context,
	req *aiv1.AskRequest,
) (*aiv1.AskResponse, error) {
	user, err := auth.RequireRole(ctx, askRoles...)
	if err != nil {
		return nil, err
	}

	question := strings.TrimSpace(req.GetQuestion())
	if question == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "question is required")
	}

	director, err := DirectorFor(req.GetDirector())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}

	conversationID := req.GetConversationId()
	var history []Message
	if conversationID != "" {
		if stored, ok := cache.Get[[]Message](ctx, s.conversations,
			conversationKey(conversationID)); ok {
			history = stored
		} else {
			// История истекла или потерялась. Продолжаем с тем же
			// идентификатором, но без контекста: это лучше, чем ошибка,
			// и видно в логе.
			s.log.InfoContext(ctx, "история диалога не найдена, начинаем заново",
				slog.String("conversation_id", conversationID))
		}
	} else {
		conversationID = uuid.NewString()
	}

	s.log.InfoContext(ctx, "вопрос директору",
		slog.String("user", user.Username),
		slog.String("director", director.Name),
		slog.String("conversation_id", conversationID))

	answer, err := s.agent.Run(ctx, AnswerRequest{
		Director: director,
		Question: question,
		History:  history,
	})
	if err != nil {
		return nil, connect.Errorf(connect.CodeUnavailable,
			"агент не смог ответить: %v", err).WithCause(err)
	}

	cache.Set(ctx, s.conversations, conversationKey(conversationID), answer.History)

	return &aiv1.AskResponse{
		ConversationId: conversationID,
		Answer:         answer.Text,
		Metrics:        metricsProto(answer.Metrics),
		Knowledge:      knowledgeProto(answer.Knowledge),
		ToolCalls:      toolCallsProto(answer.ToolCalls),
		InputTokens:    answer.InputTokens,
		OutputTokens:   answer.OutputTokens,
		Model:          answer.Model,
	}, nil
}

// ListProposals returns proposals awaiting or past a decision.
func (s *Service) ListProposals(
	ctx context.Context,
	req *aiv1.ListProposalsRequest,
) (*aiv1.ListProposalsResponse, error) {
	if _, err := auth.RequireRole(ctx, askRoles...); err != nil {
		return nil, err
	}

	items, err := s.proposals.List(ctx, req.GetDirector(),
		statusFromProto(req.GetStatus()), int(req.GetLimit()))
	if err != nil {
		return nil, connect.Errorf(connect.CodeInternal,
			"не удалось получить предложения: %v", err).WithCause(err)
	}

	out := make([]*aiv1.Proposal, 0, len(items))
	for _, p := range items {
		out = append(out, proposalProto(p))
	}
	return &aiv1.ListProposalsResponse{Proposals: out}, nil
}

// DecideProposal records a human approval or rejection.
func (s *Service) DecideProposal(
	ctx context.Context,
	req *aiv1.DecideProposalRequest,
) (*aiv1.DecideProposalResponse, error) {
	user, err := auth.RequireRole(ctx, decideRoles...)
	if err != nil {
		return nil, err
	}

	if req.GetProposalId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "proposal_id is required")
	}

	proposal, err := s.proposals.Decide(ctx, req.GetProposalId(),
		req.GetApproved(), user.Username, req.GetComment())
	if errors.Is(err, ErrProposalNotFound) {
		return nil, connect.NewError(connect.CodeNotFound, err.Error())
	}
	if err != nil {
		// Decide возвращает и предложение, и ошибку, когда решение
		// записано, но сигнал не ушёл. Клиенту важно знать об этом:
		// предложение одобрено, а выполнение не началось.
		return nil, connect.Errorf(connect.CodeInternal, "%v", err).WithCause(err)
	}

	return &aiv1.DecideProposalResponse{Proposal: proposalProto(proposal)}, nil
}

// DailySummary produces the morning summary for one director.
//
// Called by the Temporal schedule, and available on demand: the same code
// path either way, so what the schedule writes at 07:00 is exactly what a
// person sees when they ask.
func (s *Service) DailySummary(
	ctx context.Context,
	req *aiv1.DailySummaryRequest,
) (*aiv1.DailySummaryResponse, error) {
	if _, err := auth.RequireRole(ctx, askRoles...); err != nil {
		return nil, err
	}

	director, err := DirectorFor(req.GetDirector())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}

	answer, err := s.agent.Run(ctx, AnswerRequest{
		Director: director,
		Question: director.DailySummaryQuestion(),
	})
	if err != nil {
		return nil, connect.Errorf(connect.CodeUnavailable,
			"сводка не сформирована: %v", err).WithCause(err)
	}

	pending, err := s.proposals.List(ctx, director.Kind, ProposalAwaitingApproval, 20)
	if err != nil {
		// Сводка без списка предложений всё ещё полезна, поэтому
		// ошибку логируем, но ответ отдаём.
		s.log.WarnContext(ctx, "не удалось приложить предложения к сводке",
			slog.String("director", director.Name), slog.Any("error", err))
	}

	proposals := make([]*aiv1.Proposal, 0, len(pending))
	for _, p := range pending {
		proposals = append(proposals, proposalProto(p))
	}

	return &aiv1.DailySummaryResponse{
		Summary:   answer.Text,
		Metrics:   metricsProto(answer.Metrics),
		Proposals: proposals,
	}, nil
}

// ---------------------------------------------------------------------------
// Proto conversion
// ---------------------------------------------------------------------------

func metricsProto(metrics []MetricRef) []*aiv1.MetricRef {
	out := make([]*aiv1.MetricRef, 0, len(metrics))
	for _, m := range metrics {
		out = append(out, &aiv1.MetricRef{
			Measure:   m.Measure,
			Value:     m.Value,
			CubeQuery: m.CubeQuery,
		})
	}
	return out
}

func knowledgeProto(refs []KnowledgeRef) []*aiv1.KnowledgeRef {
	out := make([]*aiv1.KnowledgeRef, 0, len(refs))
	for _, k := range refs {
		out = append(out, &aiv1.KnowledgeRef{
			Document: k.Document,
			Section:  k.Section,
			Excerpt:  k.Excerpt,
			Score:    k.Score,
		})
	}
	return out
}

func toolCallsProto(calls []ToolCallRecord) []*aiv1.ToolCall {
	out := make([]*aiv1.ToolCall, 0, len(calls))
	for _, c := range calls {
		out = append(out, &aiv1.ToolCall{
			ToolName:      c.Name,
			ArgumentsJson: c.Arguments,
			ResultJson:    c.Result,
			DurationMs:    c.DurationMs,
		})
	}
	return out
}

func proposalProto(p Proposal) *aiv1.Proposal {
	out := &aiv1.Proposal{
		ProposalId:  p.ID,
		Director:    p.Director,
		ActionType:  p.ActionType,
		Title:       p.Title,
		Rationale:   p.Rationale,
		PayloadJson: p.PayloadJSON,
		Status:      statusToProto(p.Status),
		WorkflowId:  p.WorkflowID,
	}
	if !p.CreatedAt.IsZero() {
		out.CreatedAt = timestamppb.New(p.CreatedAt)
	}
	return out
}

func statusToProto(status string) aiv1.ProposalStatus {
	value, ok := aiv1.ProposalStatus_value["PROPOSAL_STATUS_"+status]
	if !ok {
		return aiv1.ProposalStatus_PROPOSAL_STATUS_UNSPECIFIED
	}
	return aiv1.ProposalStatus(value)
}

func statusFromProto(status aiv1.ProposalStatus) string {
	if status == aiv1.ProposalStatus_PROPOSAL_STATUS_UNSPECIFIED {
		return ""
	}
	return strings.TrimPrefix(status.String(), "PROPOSAL_STATUS_")
}

// assertStatusMapping fails the build if the proto enum and the database
// CHECK constraint drift apart. Called from the constructor rather than
// a test so a mismatch cannot reach a running container.
func assertStatusMapping() error {
	for _, status := range []string{
		ProposalAwaitingApproval, ProposalApproved, ProposalRejected,
		ProposalExecuted, ProposalFailed,
	} {
		if statusToProto(status) == aiv1.ProposalStatus_PROPOSAL_STATUS_UNSPECIFIED {
			return fmt.Errorf(
				"статус %q отсутствует в enum bismar.ai.v1.ProposalStatus", status)
		}
	}
	return nil
}
