package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/tools"
)

const (
	CodeApprovalRejected = "APPROVAL_REJECTED"
	CodeApprovalExpired  = "APPROVAL_EXPIRED"

	StepApproval = "approval"
	StepDispatch = "dispatch"
	StepSettle   = "settle"
)

// Pending is a proposal that passed the schema and the user's rights. Its ID is chosen once, so repeating a
// step after a crash cannot create a second action.
type Pending struct {
	tools.Proposal
	ID uuid.UUID `json:"id"`
}

// runPending does the next step of the accepted proposal. An action with a side effect takes at least two:
// it is recorded as dispatched first, and carried out only after that commit.
func (a *Agent) runPending(ctx context.Context, run *model.Run, m *Memory) (*model.Commit, error) {
	call, denied := a.deps.Registry.Authorize(callerOf(run), m.Pending.Proposal)
	if denied != nil {
		return nil, fmt.Errorf("stored proposal: %w", denied)
	}
	if call.ReadOnly() {
		result := a.read(ctx, run, m.Pending.Proposal)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return finish(m, StepTool, false, result, toolEvent(&result))
	}
	known, err := a.deps.Actions.Load(ctx, run.TenantID, m.Pending.ID, run.Input.OrderID)
	if err != nil {
		return nil, err
	}
	if run.OpenOperation != nil {
		return a.settle(ctx, run, m, call, known)
	}
	return a.dispatch(ctx, m, call, known)
}

// finish stores the result of the pending proposal, for the model to read.
func finish(m *Memory, kind string, failed bool, r Result, events ...model.NewEvent) (*model.Commit, error) {
	m.Pending = nil
	m.Results = append(m.Results, r)
	return next(m, kind, failed, events...)
}

// dispatch decides whether the action may happen now. The commit repeats the parts that others can change:
// earlier refunds of the order and the state of the approval.
func (a *Agent) dispatch(ctx context.Context, m *Memory, call tools.AuthorizedCall, known *repository.Known) (*model.Commit, error) {
	record := call.Describe(m.Pending.ID)
	action := &model.Action{Call: record, Expected: known.Refunded}
	deny := func(code, message string, failed bool) (*model.Commit, error) {
		action.Call.State, action.Call.ErrorCode = model.CallDenied, code
		c, err := finish(m, StepDispatch, failed, Result{Tool: record.Tool, Args: record.Args, Error: &tools.Error{Code: code, Message: message}},
			model.NewEvent{Type: model.EventToolDenied, Data: map[string]string{"tool": record.Tool, "code": code}})
		if err == nil {
			c.Action = action
		}
		return c, err
	}

	if approval := known.Approval; approval != nil {
		switch {
		case approval.State == model.ApprovalRejected:
			return deny(CodeApprovalRejected, "A support lead declined this action. Reason: "+approval.Reason, false)
		case approval.State == model.ApprovalExpired, !a.deps.Clock.Now().Before(approval.ExpiresAt):
			return deny(CodeApprovalExpired, "Nobody approved this action in time", false)
		case approval.State != model.ApprovalApproved:
			return nil, fmt.Errorf("approval is %s", approval.State)
		case string(approval.ArgsHash) != string(record.ArgsHash):
			return nil, errors.New("the stored action is not the one that was approved")
		}
	}

	decision, problem := a.deps.Registry.Decide(ctx, call, known.Refunded)
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case problem != nil && problem.Code == tools.CodeUnavailable:
		return next(m, StepDispatch, true) // the proposal stays, and is checked again
	case problem != nil:
		return deny(problem.Code, problem.Message, true)
	case decision.Denied != "":
		return deny(decision.Denied, decision.Message, true)
	case decision.NeedsApproval && known.Approval == nil:
		return a.ask(m, action, &decision.Evidence)
	}

	action.Call.State = model.CallDispatched
	if known.Approval != nil {
		action.ApprovalID = &known.Approval.ID // only a dispatch uses it up
	}
	c, err := next(m, StepDispatch, false, model.NewEvent{Type: model.EventToolDispatched, Data: actionEvent(&record)})
	if err != nil {
		return nil, err
	}
	c.State, c.Action = model.StateWaitingForTool, action
	return c, nil
}

func (a *Agent) ask(m *Memory, action *model.Action, evidence any) (*model.Commit, error) {
	id, err := a.deps.IDs.New()
	if err != nil {
		return nil, fmt.Errorf("create approval id: %w", err)
	}
	data, err := json.Marshal(evidence)
	if err != nil {
		return nil, fmt.Errorf("encode evidence: %w", err)
	}
	event := actionEvent(&action.Call)
	event["approval_id"] = id
	c, err := next(m, StepApproval, false, model.NewEvent{Type: model.EventApprovalRequested, Data: event})
	if err != nil {
		return nil, err
	}
	action.Call.State = model.CallProposed
	action.Ask = &model.Approval{
		ID: id, Evidence: data, RequiredRole: string(auth.RoleSupportLead), ExpiresAt: a.deps.Clock.Now().Add(a.deps.ApprovalTTL),
	}
	c.State, c.Action = model.StateWaitingForApproval, action
	return c, nil
}

// settle finds out what became of a dispatched action, and carries it out if the provider never saw it.
func (a *Agent) settle(ctx context.Context, run *model.Run, m *Memory, call tools.AuthorizedCall, known *repository.Known) (*model.Commit, error) {
	if known.Call == nil || known.Call.ID != *run.OpenOperation {
		return nil, errors.New("the open action is not the pending one")
	}
	settled, err := a.deps.Registry.Settle(ctx, call, known.Call)
	if err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var c *model.Commit
	result := Result{Tool: settled.Tool, Args: call.Args()}
	switch settled.State {
	case model.CallSucceeded:
		result.Data = json.RawMessage(`{"status":"done"}`)
		c, err = finish(m, StepSettle, false, result, model.NewEvent{Type: model.EventToolSucceeded, Data: actionEvent(&settled)})
	case model.CallFailed:
		result.Error = &tools.Error{Code: settled.ErrorCode, Message: "The service refused the request. Nothing was done"}
		c, err = finish(m, StepSettle, false, result, toolEvent(&result))
	default:
		// No checkpoint: nothing was learned. The runner limits how often this repeats.
		c = &model.Commit{State: run.State, Step: &model.Step{Kind: StepSettle, Failed: true},
			Events: []model.NewEvent{{Type: model.EventToolUnknown, Data: actionEvent(&settled)}}}
	}
	if err != nil {
		return nil, err
	}
	c.Action = &model.Action{Call: settled}
	return c, nil
}

func actionEvent(c *model.ToolCall) map[string]any {
	data := map[string]any{"tool": c.Tool}
	if c.AmountPaise > 0 {
		data["amount_paise"] = c.AmountPaise
	}
	return data
}
