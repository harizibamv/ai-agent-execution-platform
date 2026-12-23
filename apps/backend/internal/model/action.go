package model

import (
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const ToolIssueRefund = "issue_refund"

type RefundReason string

const (
	ReasonLateDelivery RefundReason = "late_delivery"
	ReasonMissingItem  RefundReason = "missing_item"
)

type ToolCallState string

const (
	CallProposed   ToolCallState = "PROPOSED" // waits for an approval
	CallDenied     ToolCallState = "DENIED"
	CallDispatched ToolCallState = "DISPATCHED" // the provider may have received it
	CallUnknown    ToolCallState = "UNKNOWN"
	CallSucceeded  ToolCallState = "SUCCEEDED"
	CallFailed     ToolCallState = "FAILED"
)

// Open means that the provider may have acted, but the outcome is not recorded.
func (s ToolCallState) Open() bool { return s == CallDispatched || s == CallUnknown }

// ToolCall is an action with an effect outside this platform. Its ID is the provider's idempotency key.
type ToolCall struct {
	ID          uuid.UUID
	Tool        string
	Args        json.RawMessage
	ArgsHash    []byte
	State       ToolCallState
	OrderID     string // only for refunds
	Reason      RefundReason
	AmountPaise int64
	ProviderRef string
	ErrorCode   string
}

// HashArgs identifies an action by its tool and canonical arguments.
func HashArgs(tool string, canonical json.RawMessage) []byte {
	sum := sha256.Sum256(append([]byte(tool+"\n"), canonical...))
	return sum[:]
}

// Refunded is what an order got back so far, with refunds whose outcome is not known yet.
type Refunded struct {
	LatePaise    int64
	MissingPaise int64
}

func (r Refunded) Total() int64 { return r.LatePaise + r.MissingPaise }

func (r Refunded) For(reason RefundReason) int64 {
	if reason == ReasonMissingItem {
		return r.MissingPaise
	}
	return r.LatePaise
}

type ApprovalState string

const (
	ApprovalRequested ApprovalState = "REQUESTED"
	ApprovalApproved  ApprovalState = "APPROVED"
	ApprovalRejected  ApprovalState = "REJECTED"
	ApprovalExpired   ApprovalState = "EXPIRED"
	ApprovalConsumed  ApprovalState = "CONSUMED"
)

// Approval allows one action, once, with exactly these arguments.
type Approval struct {
	ID           uuid.UUID
	ExecutionID  uuid.UUID
	ToolCallID   uuid.UUID
	Tool         string
	Args         json.RawMessage
	ArgsHash     []byte
	Evidence     json.RawMessage // facts from the policy check, for the reviewer
	RequiredRole string
	RequestedBy  string
	State        ApprovalState
	DecidedBy    string
	Reason       string
	DecidedAt    *time.Time
	ExpiresAt    time.Time
	CreatedAt    time.Time
}

// Action is the part of a commit that concerns one tool call. Exactly one of the four changes is made.
type Action struct {
	Call ToolCall
	// Expected is what the policy check assumed about earlier refunds. If it changed, nothing is stored.
	Expected Refunded
	// Ask is set when the action needs an approval first.
	Ask *Approval
	// ApprovalID is the approval that is used up by dispatching.
	ApprovalID *uuid.UUID
}
