package service

import (
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
)

type ApprovalService struct {
	approvals *repository.ApprovalRepository
	wait      *prometheus.HistogramVec
}

func NewApprovalService(approvals *repository.ApprovalRepository, wait *prometheus.HistogramVec) *ApprovalService {
	return &ApprovalService{approvals: approvals, wait: wait}
}

func (s *ApprovalService) Get(ctx context.Context, who auth.Identity, id uuid.UUID) (*model.Approval, error) {
	if who.Role != auth.RoleSupportLead {
		return nil, errs.Forbidden()
	}
	return s.approvals.Get(ctx, who.TenantID, string(who.Role), id)
}

// List returns one page and the cursor of the next page, or uuid.Nil on the last page.
func (s *ApprovalService) List(
	ctx context.Context, who auth.Identity, state model.ApprovalState, before uuid.UUID, limit int,
) ([]*model.Approval, uuid.UUID, error) {
	if who.Role != auth.RoleSupportLead {
		return nil, uuid.Nil, errs.Forbidden()
	}
	list, err := s.approvals.List(ctx, who.TenantID, string(who.Role), state, before, limit+1)
	if err != nil {
		return nil, uuid.Nil, err
	}
	if len(list) <= limit {
		return list, uuid.Nil, nil
	}
	return list[:limit], list[limit-1].ID, nil
}

// Decide approves or rejects one action. argsHash is what the reviewer was shown.
func (s *ApprovalService) Decide(ctx context.Context, who auth.Identity, id uuid.UUID, approve bool, argsHash, reason string) (*model.Approval, error) {
	if who.Role != auth.RoleSupportLead {
		return nil, errs.Forbidden()
	}
	hash, err := hex.DecodeString(argsHash)
	if err != nil {
		return nil, errs.BadRequest("Validation failed", errs.FieldError{Field: "args_hash", Error: "is invalid"})
	}
	a, err := s.approvals.Decide(ctx, &repository.Decision{
		TenantID: who.TenantID, UserID: who.UserID, Role: string(who.Role), ApprovalID: id, Approve: approve, ArgsHash: hash, Reason: reason,
	})
	switch {
	case errors.Is(err, repository.ErrSelfApproval):
		return nil, errs.WithCode(http.StatusForbidden, errs.CodeSelfApproval, "You cannot decide on your own request")
	case errors.Is(err, repository.ErrApprovalExpired):
		return nil, errs.WithCode(http.StatusConflict, errs.CodeApprovalExpired, "The approval has expired")
	case errors.Is(err, repository.ErrAlreadyDecided):
		return nil, errs.WithCode(http.StatusConflict, errs.CodeApprovalDecided, "The approval was already decided")
	case errors.Is(err, repository.ErrArgsMismatch):
		return nil, errs.WithCode(http.StatusConflict, errs.CodeApprovalMismatch, "The arguments are not the ones you were shown")
	case err == nil && a.DecidedAt != nil:
		s.wait.WithLabelValues(strings.ToLower(string(a.State))).Observe(a.DecidedAt.Sub(a.CreatedAt).Seconds())
	}
	return a, err
}
