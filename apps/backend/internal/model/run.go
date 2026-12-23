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
)

// Run is an execution that a worker holds, with what it needs to continue.
type Run struct {
	Execution
	Owner      string
	LeaseToken int64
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
