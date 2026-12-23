package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const MaxCheckpointBytes = 64 << 10

// Error codes of runs that ended without a result.
const (
	ErrorRecoveryExhausted  = "RECOVERY_EXHAUSTED"
	ErrorStepFailed         = "STEP_FAILED"
	ErrorActiveTimeExceeded = "ACTIVE_TIME_EXCEEDED"
	ErrorTooOld             = "MAX_AGE_EXCEEDED"
	ErrorStepLimit          = "STEP_LIMIT_EXCEEDED"
	ErrorTokenLimit         = "TOKEN_LIMIT_EXCEEDED" //nolint:gosec // an error code, not a credential
	ErrorCostLimit          = "COST_LIMIT_EXCEEDED"
	// ErrorUnresolved means that money may have moved. The scheduler keeps asking the provider.
	ErrorUnresolved = "OPERATION_UNRESOLVED"
)

// Run is an execution that a worker holds, with what it needs to continue.
type Run struct {
	Execution
	Owner      string
	LeaseToken int64
	Reserved   Budget          // what the next model call may use
	Checkpoint json.RawMessage // empty before the first step
	ActiveTime time.Duration   // time already spent, without the current step
	QueuedFor  time.Duration   // how long the run waited for this worker
}

// Lease identifies one worker's hold on a run.
type Lease struct {
	ExecutionID uuid.UUID
	Token       int64
}

func (r *Run) Lease() Lease { return Lease{ExecutionID: r.ID, Token: r.LeaseToken} }

// Commit is everything one step changes. It is stored in one transaction, or not at all.
type Commit struct {
	State      State
	Step       *Step           // nil when no work was done, as for a release
	Checkpoint json.RawMessage // nil keeps the previous one
	Events     []NewEvent
	Result     json.RawMessage
	ErrorCode  string
	Calls      []LLMCall
	LostCall   bool // a model call may have been billed, but its usage is unknown
	Action     *Action
}

// LLMCall records what one model call used. It holds no prompt or reply text.
type LLMCall struct {
	Model      string
	Purpose    string
	Input      int64
	CacheRead  int64
	CacheWrite int64
	Output     int64
	Cost       int64 // nano-USD
	Latency    time.Duration
}

func (c LLMCall) Used() Budget {
	return Budget{Tokens: c.Input + c.CacheRead + c.CacheWrite + c.Output, CostNanoUSD: c.Cost}
}

type Step struct {
	Kind      string
	Failed    bool
	StartedAt time.Time
}

type NewEvent struct {
	Type string
	Data any
}
