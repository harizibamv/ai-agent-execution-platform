package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type State string

const (
	StateCreated            State = "CREATED"
	StateQueued             State = "QUEUED"
	StateRunning            State = "RUNNING"
	StateWaitingForTool     State = "WAITING_FOR_TOOL"
	StateWaitingForApproval State = "WAITING_FOR_APPROVAL"
	StatePaused             State = "PAUSED"
	StateCompleted          State = "COMPLETED"
	StateFailed             State = "FAILED"
	StateCancelled          State = "CANCELLED"
	StateTimedOut           State = "TIMED_OUT"
)

// Input is untrusted customer text plus the order it is about.
type Input struct {
	OrderID string `json:"order_id"`
	Message string `json:"message"`
}

// Limits bound one run. A client can lower them, never raise them.
type Limits struct {
	MaxSteps         int   `json:"max_steps"`
	MaxTokens        int64 `json:"max_tokens"`
	MaxCostNanoUSD   int64 `json:"max_cost_nano_usd"`
	MaxActiveSeconds int   `json:"max_active_seconds"`
}

func DefaultLimits() Limits {
	return Limits{MaxSteps: 15, MaxTokens: 60_000, MaxCostNanoUSD: 500_000_000, MaxActiveSeconds: 300}
}

// Budget is an amount of model use.
type Budget struct {
	Tokens      int64
	CostNanoUSD int64
}

func (b Budget) Add(o Budget) Budget {
	return Budget{Tokens: b.Tokens + o.Tokens, CostNanoUSD: b.CostNanoUSD + o.CostNanoUSD}
}

// Remaining is what a run may still use, but at most atMost.
func (l Limits) Remaining(used, atMost Budget) Budget {
	return Budget{
		Tokens:      max(0, min(atMost.Tokens, l.MaxTokens-used.Tokens)),
		CostNanoUSD: max(0, min(atMost.CostNanoUSD, l.MaxCostNanoUSD-used.CostNanoUSD)),
	}
}

type Execution struct {
	ID           uuid.UUID
	TenantID     string
	UserID       string
	UserRole     string
	Agent        string
	State        State
	Version      int64
	Input        Input
	Limits       Limits
	LastEventSeq int64
	Traceparent  string
	CreatedAt    time.Time
	UpdatedAt    time.Time

	Steps           int
	Failures        int // failed steps in a row
	CancelRequested bool
	PauseRequested  bool
	Result          json.RawMessage
	ErrorCode       string
	FinishedAt      *time.Time
	ModelCalls      int
	Used            Budget
	OpenOperation   *uuid.UUID // a tool call whose outcome is not recorded yet
}

const (
	EventExecutionQueued    = "execution.queued"
	EventExecutionStarted   = "execution.started"
	EventExecutionRecovered = "execution.recovered"
	EventExecutionPaused    = "execution.paused"
	EventExecutionCompleted = "execution.completed"
	EventExecutionFailed    = "execution.failed"
	EventExecutionCancelled = "execution.cancelled"
	EventExecutionTimedOut  = "execution.timed_out"
	EventStepCompleted      = "step.completed"
	EventStepFailed         = "step.failed"
	EventPlanCreated        = "plan.created"
	EventToolSucceeded      = "tool.succeeded"
	EventToolFailed         = "tool.failed"
	EventToolDenied         = "tool.denied"
	EventToolDispatched     = "tool.dispatched"
	EventToolUnknown        = "tool.unknown"
	EventApprovalRequested  = "approval.requested"
	EventApprovalDecided    = "approval.decided"
	EventApprovalExpired    = "approval.expired"

	OutboxDispatch = "execution.dispatch"
)

type Event struct {
	Seq  int64           `json:"seq"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
	At   time.Time       `json:"at"`
}

// OutboxMessage is work recorded in the same transaction as the change that caused it.
type OutboxMessage struct {
	ID       uuid.UUID
	TenantID string
	Kind     string
	Payload  json.RawMessage
}

// DispatchPayload tells a worker that a run is ready. The database, not the message, holds the truth.
type DispatchPayload struct {
	TenantID    string    `json:"tenant_id"`
	ExecutionID uuid.UUID `json:"execution_id"`
}
