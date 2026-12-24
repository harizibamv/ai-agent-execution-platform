package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/agent"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/llm"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
)

const idempotencyKeyLifetime = 7 * 24 * time.Hour

type ExecutionService struct {
	executions *repository.ExecutionRepository
	control    *repository.ControlRepository
	actions    *repository.ActionRepository
	clock      clock.Clock
	ids        idgen.Generator
}

func NewExecutionService(
	executions *repository.ExecutionRepository, control *repository.ControlRepository, actions *repository.ActionRepository,
	clk clock.Clock, ids idgen.Generator,
) *ExecutionService {
	return &ExecutionService{executions: executions, control: control, actions: actions, clock: clk, ids: ids}
}

// LimitOverrides holds the limits a client asked for. Nil means the default.
type LimitOverrides struct {
	MaxSteps         *int   `json:"max_steps,omitempty"`
	MaxTokens        *int64 `json:"max_tokens,omitempty"`
	MaxActiveSeconds *int   `json:"max_active_seconds,omitempty"`
}

type SubmitRequest struct {
	Agent          string         `json:"agent"`
	Input          model.Input    `json:"input"`
	Limits         LimitOverrides `json:"limits"`
	IdempotencyKey string         `json:"-"`
}

// Submit saves the run and queues it. It never waits for a model or for Redis.
func (s *ExecutionService) Submit(ctx context.Context, who auth.Identity, req SubmitRequest) (*model.Execution, bool, error) {
	if who.Role != auth.RoleCustomer && who.Role != auth.RoleSupportAgent {
		return nil, false, errs.Forbidden()
	}
	if llm.EstimateTokens(req.Input.Message) > agent.MaxMessageTokens {
		return nil, false, errs.BadRequest("Validation failed", errs.FieldError{Field: "input.message", Error: "is too long"})
	}
	// Hashing the decoded request means that spacing and field order do not matter.
	canonical, err := json.Marshal(req)
	if err != nil {
		return nil, false, fmt.Errorf("encode request: %w", err)
	}
	hash := sha256.Sum256(canonical)
	id, err := s.ids.New()
	if err != nil {
		return nil, false, fmt.Errorf("create execution id: %w", err)
	}
	outboxID, err := s.ids.New()
	if err != nil {
		return nil, false, fmt.Errorf("create outbox id: %w", err)
	}

	now := s.clock.Now().Truncate(time.Microsecond) // PostgreSQL precision
	run, replayed, err := s.executions.Submit(ctx, &repository.SubmitParams{
		Execution: model.Execution{
			ID: id, TenantID: who.TenantID, UserID: who.UserID, UserRole: string(who.Role),
			Agent: req.Agent, State: model.StateQueued, Version: 1,
			Input: req.Input, Limits: applyLimits(req.Limits),
			Traceparent: traceparent(ctx), CreatedAt: now, UpdatedAt: now,
		},
		IdempotencyKey: req.IdempotencyKey,
		RequestHash:    hash[:],
		KeyExpiresAt:   now.Add(idempotencyKeyLifetime),
		OutboxID:       outboxID,
	})
	var quota repository.QuotaError
	switch {
	case errors.As(err, &repository.IdempotencyMismatchError{}):
		return nil, false, errs.WithCode(http.StatusConflict, errs.CodeIdempotencyConflict,
			"This Idempotency-Key was already used with a different request")
	case errors.As(err, &quota):
		message := "The tenant has too many active runs. Try again when some have finished"
		if quota.Quota == model.QuotaDailyCost {
			message = "The tenant's model budget for today is used up. It starts again at 00:00 UTC"
		}
		return nil, false, errs.WithCode(http.StatusTooManyRequests, errs.CodeQuotaExceeded, message)
	case errors.Is(err, repository.ErrUnknownTenant):
		return nil, false, errs.Forbidden()
	case err != nil:
		return nil, false, err
	}
	return run, replayed, nil
}

func applyLimits(o LimitOverrides) model.Limits {
	l := model.DefaultLimits()
	if o.MaxSteps != nil {
		l.MaxSteps = min(l.MaxSteps, *o.MaxSteps)
	}
	if o.MaxTokens != nil {
		l.MaxTokens = min(l.MaxTokens, *o.MaxTokens)
	}
	if o.MaxActiveSeconds != nil {
		l.MaxActiveSeconds = min(l.MaxActiveSeconds, *o.MaxActiveSeconds)
	}
	return l
}

// traceparent saves the trace, so that work after a crash or an approval joins the same one.
func traceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier["traceparent"]
}

func visibleUser(who auth.Identity) string {
	if who.SeesWholeTenant() {
		return ""
	}
	return who.UserID
}

// Get returns the run and its actions.
func (s *ExecutionService) Get(ctx context.Context, who auth.Identity, id uuid.UUID) (*model.Execution, []*model.ToolCall, error) {
	run, err := s.executions.Get(ctx, who.TenantID, visibleUser(who), id)
	if err != nil {
		return nil, nil, err
	}
	actions, err := s.actions.List(ctx, who.TenantID, id)
	return run, actions, err
}

// Events returns the run's events after the given number.
func (s *ExecutionService) Events(ctx context.Context, who auth.Identity, id uuid.UUID, after int64, limit int) (*repository.EventPage, error) {
	return s.executions.Events(ctx, who.TenantID, visibleUser(who), id, after, limit)
}

// List returns one page and the cursor of the next page, or uuid.Nil on the last page.
func (s *ExecutionService) List(
	ctx context.Context, who auth.Identity, state model.State, before uuid.UUID, limit int,
) ([]*model.Execution, uuid.UUID, error) {
	list, err := s.executions.List(ctx, repository.ListParams{
		TenantID: who.TenantID, UserID: visibleUser(who), State: state, Before: before, Limit: limit + 1,
	})
	if err != nil {
		return nil, uuid.Nil, err
	}
	if len(list) <= limit {
		return list, uuid.Nil, nil
	}
	return list[:limit], list[limit-1].ID, nil
}

// Cancel ends a run that no worker holds. Otherwise the worker ends it after its current step.
func (s *ExecutionService) Cancel(ctx context.Context, who auth.Identity, id uuid.UUID) (*model.Execution, error) {
	if who.Role != auth.RoleCustomer && who.Role != auth.RoleOperator {
		return nil, errs.Forbidden()
	}
	return controlled(s.control.Cancel(ctx, who.TenantID, visibleUser(who), id))
}

// Pause asks the worker to stop after its current step. A queued run is paused when it is claimed.
func (s *ExecutionService) Pause(ctx context.Context, who auth.Identity, id uuid.UUID) (*model.Execution, error) {
	if who.Role != auth.RoleOperator {
		return nil, errs.Forbidden()
	}
	return controlled(s.control.Pause(ctx, who.TenantID, id))
}

// Resume queues a paused run again, or withdraws a pause that has not taken effect.
func (s *ExecutionService) Resume(ctx context.Context, who auth.Identity, id uuid.UUID) (*model.Execution, error) {
	if who.Role != auth.RoleOperator {
		return nil, errs.Forbidden()
	}
	return controlled(s.control.Resume(ctx, who.TenantID, id))
}

func controlled(run *model.Execution, err error) (*model.Execution, error) {
	if errors.Is(err, repository.ErrInvalidTransition) {
		return nil, errs.WithCode(http.StatusConflict, errs.CodeInvalidState, "The run's state does not allow this")
	}
	return run, err
}
