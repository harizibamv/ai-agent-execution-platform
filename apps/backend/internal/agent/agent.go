// Package agent works on one support case, one step at a time. The model proposes; this package decides
// what a reply means, and the runner decides when the run stops.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/llm"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/tools"
)

// Memory is the checkpoint: everything needed to continue after a crash.
type Memory struct {
	Planned     bool       `json:"planned"`
	PlanProblem string     `json:"plan_problem,omitempty"` // why the first plan was rejected
	Plan        []PlanStep `json:"plan,omitempty"`
	Results     []Result   `json:"results,omitempty"`
	Pending     *Pending   `json:"pending,omitempty"` // accepted, but not finished
}

type Result struct {
	Tool  string          `json:"tool"`
	Args  json.RawMessage `json:"args,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
	Error *tools.Error    `json:"error,omitempty"`
}

const (
	maxParallelReads = 4
	maxReplyRunes    = 4_000
	maxStoredResults = 40 << 10

	StepPlan   = "plan"
	StepGather = "gather"
	StepAct    = "act"
	StepTool   = "tool"
)

// Actions reads what the database holds about a proposed action.
type Actions interface {
	Load(ctx context.Context, tenantID string, callID uuid.UUID, orderID string) (*repository.Known, error)
}

type Deps struct {
	Provider    llm.Provider
	Registry    *tools.Registry
	Actions     Actions
	Clock       clock.Clock
	IDs         idgen.Generator
	ApprovalTTL time.Duration
}

type Agent struct {
	deps  Deps
	price llm.Price
}

func New(d Deps) (*Agent, error) {
	price, err := llm.PriceOf(d.Provider.Model())
	if err != nil {
		return nil, err
	}
	return &Agent{deps: d, price: price}, nil
}

func (a *Agent) CallBudget() model.Budget { return CallBudget(a.price) }

func callerOf(run *model.Run) tools.Caller {
	return tools.Caller{TenantID: run.TenantID, UserID: run.UserID, Role: auth.Role(run.UserRole), OrderID: run.Input.OrderID}
}

// Step does the next piece of work. It returns an error only for faults in this program.
func (a *Agent) Step(ctx context.Context, run *model.Run) (*model.Commit, error) {
	var m Memory
	if len(run.Checkpoint) > 0 {
		if err := json.Unmarshal(run.Checkpoint, &m); err != nil {
			return nil, fmt.Errorf("read checkpoint: %w", err)
		}
	}
	if !m.Planned {
		return a.plan(ctx, run, &m)
	}
	if m.Pending != nil {
		return a.runPending(ctx, run, &m)
	}
	if steps := ready(m.Plan, maxParallelReads); len(steps) > 0 {
		return a.gather(ctx, run, &m, steps)
	}
	return a.act(ctx, run, &m)
}

func next(m *Memory, kind string, failed bool, events ...model.NewEvent) (*model.Commit, error) {
	m.forgetOldData()
	data, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("write checkpoint: %w", err)
	}
	return &model.Commit{State: model.StateRunning, Step: &model.Step{Kind: kind, Failed: failed}, Checkpoint: data, Events: events}, nil
}

// forgetOldData keeps the checkpoint below its limit.
func (m *Memory) forgetOldData() {
	size := 0
	for i := len(m.Results) - 1; i >= 0; i-- {
		if size += len(m.Results[i].Data); size > maxStoredResults {
			m.Results[i].Data = nil
		}
	}
}

func (a *Agent) plan(ctx context.Context, run *model.Run, m *Memory) (*model.Commit, error) {
	reply, c, err := a.call(ctx, run, m, StepPlan, &llm.Request{
		Purpose: llm.PurposePlan, System: planPrompt, Schema: json.RawMessage(planSchema),
	})
	if reply == nil {
		return c, err
	}
	steps, problem := []PlanStep(nil), errors.New(reply.Problem)
	if reply.Problem == "" {
		steps, problem = parsePlan(reply.Text, a.deps.Registry, callerOf(run))
	}
	if problem != nil && m.PlanProblem == "" {
		m.PlanProblem = problem.Error() // one attempt to correct it
		c, err = next(m, StepPlan, true)
		return withCall(c, reply.record), err
	}
	source := "model"
	if problem != nil {
		source = "default"
		if steps, err = defaultPlan(run.Input.OrderID); err != nil {
			return nil, err
		}
	}
	m.Planned, m.Plan, m.PlanProblem = true, steps, ""
	c, err = next(m, StepPlan, false, model.NewEvent{Type: model.EventPlanCreated, Data: map[string]any{"steps": len(steps), "source": source}})
	return withCall(c, reply.record), err
}

func withCall(c *model.Commit, call model.LLMCall) *model.Commit {
	if c != nil {
		c.Calls = []model.LLMCall{call}
	}
	return c
}

// gather runs independent reads at the same time and stores them in one commit.
func (a *Agent) gather(ctx context.Context, run *model.Run, m *Memory, steps []int) (*model.Commit, error) {
	results := make([]Result, len(steps))
	var wg sync.WaitGroup
	for i, n := range steps {
		wg.Go(func() { results[i] = a.read(ctx, run, tools.Proposal{Tool: m.Plan[n].Tool, Args: m.Plan[n].Args}) })
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	events := make([]model.NewEvent, len(steps))
	for i, n := range steps {
		m.Plan[n].State = StepDone
		if results[i].Error != nil {
			m.Plan[n].State = StepFailed
		}
		events[i] = toolEvent(&results[i])
	}
	m.Results = append(m.Results, results...)
	return next(m, StepGather, false, events...)
}

// read authorizes again, because the proposal comes from the checkpoint and not from this process.
func (a *Agent) read(ctx context.Context, run *model.Run, p tools.Proposal) Result {
	r := Result{Tool: p.Tool, Args: p.Args}
	defer func() {
		if recover() != nil {
			r.Data, r.Error = nil, &tools.Error{Code: tools.CodeInternal, Message: "The tool failed"}
		}
	}()
	call, denied := a.deps.Registry.Authorize(callerOf(run), p)
	if denied != nil {
		r.Error = denied
		return r
	}
	r.Data, r.Error = a.deps.Registry.Read(ctx, call)
	return r
}

func toolEvent(r *Result) model.NewEvent {
	if r.Error == nil {
		return model.NewEvent{Type: model.EventToolSucceeded, Data: map[string]string{"tool": r.Tool}}
	}
	return model.NewEvent{Type: model.EventToolFailed, Data: map[string]string{"tool": r.Tool, "code": r.Error.Code}}
}

// act lets the model choose one tool call or the final reply.
func (a *Agent) act(ctx context.Context, run *model.Run, m *Memory) (*model.Commit, error) {
	caller := callerOf(run)
	reply, c, err := a.call(ctx, run, m, StepAct, &llm.Request{Purpose: llm.PurposeAct, System: systemPrompt, Tools: a.deps.Registry.For(caller.Role)})
	if reply == nil {
		return c, err
	}
	switch {
	case reply.Problem != "":
		c, err = next(m, StepAct, true)
	case reply.ToolCall != nil:
		p := tools.Proposal{Tool: reply.ToolCall.Name, Args: reply.ToolCall.Args}
		call, denied := a.deps.Registry.Authorize(caller, p)
		if denied != nil {
			// The refused arguments are not kept: they can be of any size and shape.
			m.Results = append(m.Results, Result{Tool: truncate(p.Tool, 64), Error: denied})
			c, err = next(m, StepAct, true, model.NewEvent{Type: model.EventToolDenied, Data: map[string]string{"tool": truncate(p.Tool, 64), "code": denied.Code}})
			break
		}
		id, idErr := a.deps.IDs.New()
		if idErr != nil {
			return nil, fmt.Errorf("create action id: %w", idErr)
		}
		m.Pending = &Pending{Proposal: tools.Proposal{Tool: call.Name(), Args: call.Args()}, ID: id}
		c, err = next(m, StepAct, false)
	default:
		// The text is only ever stored as the reply, whatever it says about the run's state.
		c, err = next(m, StepAct, false)
		if err == nil {
			c.State = model.StateCompleted
			c.Result, err = json.Marshal(map[string]string{"reply": truncate(strings.TrimSpace(reply.Text), maxReplyRunes)})
		}
	}
	return withCall(c, reply.record), err
}

var tracer = otel.Tracer(config.ServiceName)

type reply struct {
	*llm.Response
	record model.LLMCall
}

// call checks the limits and calls the model. Without a reply, the caller must return the commit or error.
func (a *Agent) call(ctx context.Context, run *model.Run, m *Memory, kind string, r *llm.Request) (*reply, *model.Commit, error) {
	if run.ModelCalls >= run.Limits.MaxSteps {
		return nil, &model.Commit{State: model.StateFailed, ErrorCode: model.ErrorStepLimit}, nil
	}
	sections, err := buildContext(run, m)
	if err != nil {
		return nil, nil, err
	}
	r.Sections = sections
	input, err := a.deps.Provider.CountInput(ctx, r)
	if err != nil {
		return a.failedCall(ctx, m, kind, false, err)
	}
	// Input and output must fit in what the previous commit reserved.
	byTokens := run.Reserved.Tokens - input
	byCost := (run.Reserved.CostNanoUSD - a.price.WorstCase(input, 0)) / a.price.Output
	r.MaxOutput = min(maxOutputTokens, byTokens, byCost)
	if r.MaxOutput < minOutputTokens {
		code := model.ErrorTokenLimit
		if byCost < byTokens {
			code = model.ErrorCostLimit
		}
		return nil, &model.Commit{State: model.StateFailed, ErrorCode: code}, nil
	}
	start := time.Now()
	callCtx, span := tracer.Start(ctx, "model "+string(r.Purpose), trace.WithAttributes(attribute.String("model", a.deps.Provider.Model())))
	defer span.End()
	res, err := a.deps.Provider.Complete(callCtx, r)
	if err != nil {
		span.SetStatus(codes.Error, "no usable answer")
		var e *llm.Error
		lost := !errors.As(err, &e) || e.Kind == llm.ErrorUnknown
		return a.failedCall(ctx, m, kind, lost, err)
	}
	span.SetAttributes(attribute.Int64("input_tokens", res.Usage.Input), attribute.Int64("output_tokens", res.Usage.Output))
	return &reply{Response: res, record: model.LLMCall{
		Model: a.deps.Provider.Model(), Purpose: string(r.Purpose),
		Input: res.Usage.Input, CacheRead: res.Usage.CacheRead, CacheWrite: res.Usage.CacheWrite, Output: res.Usage.Output,
		Cost: a.price.Cost(res.Usage), Latency: time.Since(start),
	}}, nil, nil
}

func (a *Agent) failedCall(ctx context.Context, m *Memory, kind string, lost bool, cause error) (*reply, *model.Commit, error) {
	if ctx.Err() != nil {
		return nil, nil, cause // the runner handles time limits and lost leases
	}
	c, err := next(m, kind, true)
	if err != nil {
		return nil, nil, err
	}
	c.LostCall = lost
	return nil, c, nil
}

func truncate(s string, runes int) string {
	if r := []rune(s); len(r) > runes {
		return string(r[:runes])
	}
	return s
}
