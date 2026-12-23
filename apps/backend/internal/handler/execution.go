package handler

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/middleware"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/service"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/validation"
)

const (
	HeaderIdempotencyKey      = "Idempotency-Key"
	HeaderIdempotencyReplayed = "Idempotent-Replayed"
	defaultPageSize           = 20
)

var idempotencyKeyPattern = regexp.MustCompile(`^[\x21-\x7E]{1,128}$`)

type ExecutionHandler struct {
	executions *service.ExecutionService
}

func NewExecutionHandler(executions *service.ExecutionService) *ExecutionHandler {
	return &ExecutionHandler{executions: executions}
}

type submitRequest struct {
	Agent string `json:"agent" validate:"required,oneof=support-resolution"`
	Input struct {
		OrderID string `json:"order_id" validate:"required,max=64"`
		Message string `json:"message" validate:"required,max=2000"`
	} `json:"input" validate:"required"`
	Limits struct {
		MaxSteps         *int   `json:"max_steps" validate:"omitempty,min=1"`
		MaxTokens        *int64 `json:"max_tokens" validate:"omitempty,min=1"`
		MaxActiveSeconds *int   `json:"max_active_seconds" validate:"omitempty,min=1"`
	} `json:"limits"`
}

func (r *submitRequest) Validate() error {
	r.Input.OrderID = strings.TrimSpace(r.Input.OrderID)
	r.Input.Message = strings.TrimSpace(r.Input.Message)
	return validation.Struct(r)
}

type submitResponse struct {
	ExecutionID uuid.UUID   `json:"execution_id"`
	State       model.State `json:"state"`
}

func (h *ExecutionHandler) Submit(c echo.Context, req *submitRequest) (*submitResponse, error) {
	key := c.Request().Header.Get(HeaderIdempotencyKey)
	if !idempotencyKeyPattern.MatchString(key) {
		return nil, errs.BadRequest("Validation failed", errs.FieldError{
			Field: HeaderIdempotencyKey, Error: "is required and must have 1 to 128 visible ASCII characters",
		})
	}
	run, replayed, err := h.executions.Submit(c.Request().Context(), middleware.Identity(c), service.SubmitRequest{
		Agent:          req.Agent,
		Input:          model.Input{OrderID: req.Input.OrderID, Message: req.Input.Message},
		Limits:         service.LimitOverrides(req.Limits),
		IdempotencyKey: key,
	})
	if err != nil {
		return nil, err
	}
	if replayed {
		c.Response().Header().Set(HeaderIdempotencyReplayed, "true")
	}
	middleware.Logger(c).Info().Stringer("execution_id", run.ID).Bool("replayed", replayed).Msg("execution submitted")
	return &submitResponse{ExecutionID: run.ID, State: run.State}, nil
}

type executionResponse struct {
	ExecutionID uuid.UUID    `json:"execution_id"`
	Agent       string       `json:"agent"`
	State       model.State  `json:"state"`
	Version     int64        `json:"version"`
	OrderID     string       `json:"order_id"`
	Limits      model.Limits `json:"limits"`
	CreatedAt   time.Time    `json:"created_at"`
	UpdatedAt   time.Time    `json:"updated_at"`

	Steps           int             `json:"steps"`
	Usage           usageResponse   `json:"usage"`
	CancelRequested bool            `json:"cancel_requested"`
	PauseRequested  bool            `json:"pause_requested"`
	Result          json.RawMessage `json:"result,omitempty"`
	ErrorCode       string          `json:"error_code,omitempty"`
	FinishedAt      *time.Time      `json:"finished_at,omitempty"`
	// Actions is only filled in for a single run.
	Actions []actionResponse `json:"actions,omitempty"`
}

// actionResponse is something the agent did, or tried to do, outside this platform.
type actionResponse struct {
	Tool        string              `json:"tool"`
	State       model.ToolCallState `json:"state"`
	AmountPaise int64               `json:"amount_paise,omitempty"`
	Reference   string              `json:"reference,omitempty"`
	ErrorCode   string              `json:"error_code,omitempty"`
}

type usageResponse struct {
	ModelCalls  int   `json:"model_calls"`
	Tokens      int64 `json:"tokens"`
	CostNanoUSD int64 `json:"cost_nano_usd"`
}

func toResponse(e *model.Execution) *executionResponse {
	if e.FinishedAt != nil {
		utc := e.FinishedAt.UTC()
		e.FinishedAt = &utc
	}
	return &executionResponse{
		ExecutionID: e.ID, Agent: e.Agent, State: e.State, Version: e.Version, OrderID: e.Input.OrderID,
		Limits: e.Limits, CreatedAt: e.CreatedAt.UTC(), UpdatedAt: e.UpdatedAt.UTC(),
		Usage: usageResponse{ModelCalls: e.ModelCalls, Tokens: e.Used.Tokens, CostNanoUSD: e.Used.CostNanoUSD},
		Steps: e.Steps, CancelRequested: e.CancelRequested, PauseRequested: e.PauseRequested,
		Result: e.Result, ErrorCode: e.ErrorCode, FinishedAt: e.FinishedAt,
	}
}

type getRequest struct {
	ID string `json:"-" param:"id" validate:"required,uuid"`
}

func (r *getRequest) Validate() error { return validation.Struct(r) }

func (h *ExecutionHandler) Get(c echo.Context, req *getRequest) (*executionResponse, error) {
	id, err := uuid.Parse(req.ID)
	if err != nil {
		return nil, errs.NotFound()
	}
	run, actions, err := h.executions.Get(c.Request().Context(), middleware.Identity(c), id)
	if err != nil {
		return nil, err
	}
	res := toResponse(run)
	for _, a := range actions {
		res.Actions = append(res.Actions, actionResponse{
			Tool: a.Tool, State: a.State, AmountPaise: a.AmountPaise, Reference: a.ProviderRef, ErrorCode: a.ErrorCode,
		})
	}
	return res, nil
}

func (h *ExecutionHandler) Cancel(c echo.Context, req *getRequest) (*executionResponse, error) {
	return control(c, req, h.executions.Cancel)
}

func (h *ExecutionHandler) Pause(c echo.Context, req *getRequest) (*executionResponse, error) {
	return control(c, req, h.executions.Pause)
}

func (h *ExecutionHandler) Resume(c echo.Context, req *getRequest) (*executionResponse, error) {
	return control(c, req, h.executions.Resume)
}

func control(
	c echo.Context, req *getRequest, act func(context.Context, auth.Identity, uuid.UUID) (*model.Execution, error),
) (*executionResponse, error) {
	id, err := uuid.Parse(req.ID)
	if err != nil {
		return nil, errs.NotFound()
	}
	run, err := act(c.Request().Context(), middleware.Identity(c), id)
	if err != nil {
		return nil, err
	}
	return toResponse(run), nil
}

type listRequest struct {
	State string `json:"-" query:"state" validate:"omitempty,oneof=CREATED QUEUED RUNNING WAITING_FOR_TOOL WAITING_FOR_APPROVAL PAUSED COMPLETED FAILED CANCELLED TIMED_OUT"`
	// Cursor is the next_cursor of the previous page.
	Cursor string `json:"-" query:"cursor" validate:"omitempty,uuid"`
	Limit  int    `json:"-" query:"limit" validate:"min=1,max=100"`
}

func (r *listRequest) Validate() error {
	if r.Limit == 0 {
		r.Limit = defaultPageSize
	}
	return validation.Struct(r)
}

type listResponse struct {
	Data       []*executionResponse `json:"data"`
	NextCursor string               `json:"next_cursor,omitempty"`
}

func parseCursor(cursor string) (uuid.UUID, error) {
	if cursor == "" {
		return uuid.Nil, nil
	}
	id, err := uuid.Parse(cursor)
	if err != nil {
		return uuid.Nil, errs.BadRequest("Validation failed", errs.FieldError{Field: "cursor", Error: "is invalid"})
	}
	return id, nil
}

func (h *ExecutionHandler) List(c echo.Context, req *listRequest) (*listResponse, error) {
	before, err := parseCursor(req.Cursor)
	if err != nil {
		return nil, err
	}
	list, next, err := h.executions.List(c.Request().Context(), middleware.Identity(c), model.State(req.State), before, req.Limit)
	if err != nil {
		return nil, err
	}
	res := &listResponse{Data: make([]*executionResponse, 0, len(list))}
	for _, e := range list {
		res.Data = append(res.Data, toResponse(e))
	}
	if next != uuid.Nil {
		res.NextCursor = next.String()
	}
	return res, nil
}
