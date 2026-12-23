package handler

import (
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/middleware"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/service"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/validation"
)

type ApprovalHandler struct {
	approvals *service.ApprovalService
}

func NewApprovalHandler(approvals *service.ApprovalService) *ApprovalHandler {
	return &ApprovalHandler{approvals: approvals}
}

type approvalResponse struct {
	ApprovalID  uuid.UUID           `json:"approval_id"`
	ExecutionID uuid.UUID           `json:"execution_id"`
	State       model.ApprovalState `json:"state"`
	Tool        string              `json:"tool"`
	Args        json.RawMessage     `json:"args"`
	ArgsHash    string              `json:"args_hash"`
	Evidence    json.RawMessage     `json:"evidence"`
	RequestedBy string              `json:"requested_by"`
	ExpiresAt   time.Time           `json:"expires_at"`
	CreatedAt   time.Time           `json:"created_at"`
	DecidedBy   string              `json:"decided_by,omitempty"`
	DecidedAt   *time.Time          `json:"decided_at,omitempty"`
	Reason      string              `json:"reason,omitempty"`
}

func toApprovalResponse(a *model.Approval) *approvalResponse {
	if a.DecidedAt != nil {
		utc := a.DecidedAt.UTC()
		a.DecidedAt = &utc
	}
	return &approvalResponse{
		ApprovalID: a.ID, ExecutionID: a.ExecutionID, State: a.State, Tool: a.Tool, Args: a.Args, ArgsHash: hex.EncodeToString(a.ArgsHash),
		Evidence: a.Evidence, RequestedBy: a.RequestedBy, ExpiresAt: a.ExpiresAt.UTC(), CreatedAt: a.CreatedAt.UTC(),
		DecidedBy: a.DecidedBy, DecidedAt: a.DecidedAt, Reason: a.Reason,
	}
}

func (h *ApprovalHandler) Get(c echo.Context, req *getRequest) (*approvalResponse, error) {
	id, err := uuid.Parse(req.ID)
	if err != nil {
		return nil, errs.NotFound()
	}
	a, err := h.approvals.Get(c.Request().Context(), middleware.Identity(c), id)
	if err != nil {
		return nil, err
	}
	return toApprovalResponse(a), nil
}

type listApprovalsRequest struct {
	State  string `json:"-" query:"state" validate:"omitempty,oneof=REQUESTED APPROVED REJECTED EXPIRED CONSUMED"`
	Cursor string `json:"-" query:"cursor" validate:"omitempty,uuid"`
	Limit  int    `json:"-" query:"limit" validate:"min=1,max=100"`
}

func (r *listApprovalsRequest) Validate() error {
	if r.Limit == 0 {
		r.Limit = defaultPageSize
	}
	return validation.Struct(r)
}

type listApprovalsResponse struct {
	Data       []*approvalResponse `json:"data"`
	NextCursor string              `json:"next_cursor,omitempty"`
}

func (h *ApprovalHandler) List(c echo.Context, req *listApprovalsRequest) (*listApprovalsResponse, error) {
	before, err := parseCursor(req.Cursor)
	if err != nil {
		return nil, err
	}
	list, next, err := h.approvals.List(c.Request().Context(), middleware.Identity(c), model.ApprovalState(req.State), before, req.Limit)
	if err != nil {
		return nil, err
	}
	res := &listApprovalsResponse{Data: make([]*approvalResponse, 0, len(list))}
	for _, a := range list {
		res.Data = append(res.Data, toApprovalResponse(a))
	}
	if next != uuid.Nil {
		res.NextCursor = next.String()
	}
	return res, nil
}

type decideRequest struct {
	ID       string `json:"-" param:"id" validate:"required,uuid"`
	Decision string `json:"decision" validate:"required,oneof=approve reject"`
	ArgsHash string `json:"args_hash" validate:"required,len=64,hexadecimal"`
	Reason   string `json:"reason" validate:"max=500"`
}

func (r *decideRequest) Validate() error {
	r.Reason = strings.TrimSpace(r.Reason)
	return validation.Struct(r)
}

func (h *ApprovalHandler) Decide(c echo.Context, req *decideRequest) (*approvalResponse, error) {
	id, err := uuid.Parse(req.ID)
	if err != nil {
		return nil, errs.NotFound()
	}
	a, err := h.approvals.Decide(c.Request().Context(), middleware.Identity(c), id, req.Decision == "approve", req.ArgsHash, req.Reason)
	if err != nil {
		return nil, err
	}
	middleware.Logger(c).Info().Stringer("approval_id", a.ID).Stringer("execution_id", a.ExecutionID).Str("state", string(a.State)).Msg("approval decided")
	return toApprovalResponse(a), nil
}
