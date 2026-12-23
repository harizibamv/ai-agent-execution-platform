package agent

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/tools"
)

type StepState string

const (
	StepPending StepState = "PENDING"
	StepDone    StepState = "DONE"
	StepFailed  StepState = "FAILED"
	StepSkipped StepState = "SKIPPED"
)

// PlanStep reads one fact. Plans never contain actions with side effects: those are decided later, when
// the facts are known.
type PlanStep struct {
	ID        string          `json:"id"`
	Tool      string          `json:"tool"`
	Args      json.RawMessage `json:"args"`
	DependsOn []string        `json:"depends_on,omitempty"`
	State     StepState       `json:"state"`
}

const maxPlanSteps = 8

// planSchema has no limits on numbers or lengths, because the API does not accept them. parsePlan checks.
const planSchema = `{"type":"object","properties":{"steps":{"type":"array","items":{"type":"object","properties":{
"id":{"type":"string"},
"tool":{"type":"string","enum":["get_order","get_delivery_timeline","search_policy"]},
"args":{"type":"object","properties":{"order_id":{"type":["string","null"]},"topic":{"type":["string","null"]}},"required":["order_id","topic"],"additionalProperties":false},
"depends_on":{"type":"array","items":{"type":"string"}}},
"required":["id","tool","args","depends_on"],"additionalProperties":false}}},"required":["steps"],"additionalProperties":false}`

// parsePlan accepts a plan only if every step is known, allowed and reachable.
func parsePlan(text string, registry *tools.Registry, caller tools.Caller) ([]PlanStep, error) {
	var plan struct {
		Steps []PlanStep `json:"steps"`
	}
	if err := json.Unmarshal([]byte(text), &plan); err != nil {
		return nil, errors.New("the plan is not valid JSON")
	}
	if len(plan.Steps) == 0 || len(plan.Steps) > maxPlanSteps {
		return nil, fmt.Errorf("a plan has 1 to %d steps", maxPlanSteps)
	}
	index := make(map[string]int, len(plan.Steps))
	for i := range plan.Steps {
		s := &plan.Steps[i]
		if _, duplicate := index[s.ID]; s.ID == "" || len(s.ID) > 32 || duplicate {
			return nil, errors.New("every step needs its own short id")
		}
		index[s.ID] = i
		s.State = StepPending
		var args map[string]any
		if err := json.Unmarshal(s.Args, &args); err != nil {
			return nil, fmt.Errorf("step %d has invalid arguments", i+1)
		}
		for name, value := range args {
			if value == nil {
				delete(args, name)
			}
		}
		raw, err := json.Marshal(args)
		if err != nil {
			return nil, fmt.Errorf("step %d has invalid arguments", i+1)
		}
		call, denied := registry.Authorize(caller, tools.Proposal{Tool: s.Tool, Args: raw})
		if denied != nil {
			return nil, fmt.Errorf("step %d: %s", i+1, denied.Message)
		}
		if !call.ReadOnly() {
			return nil, fmt.Errorf("step %d: a plan may only read", i+1)
		}
		s.Args = call.Args()
	}
	return plan.Steps, checkOrder(plan.Steps, index)
}

// checkOrder finds unknown dependencies and cycles: it removes steps whose dependencies are all removed,
// until nothing changes. Steps that are left depend on each other.
func checkOrder(steps []PlanStep, index map[string]int) error {
	removed := make([]bool, len(steps))
	for left := len(steps); left > 0; {
		before := left
		for i, s := range steps {
			if removed[i] {
				continue
			}
			ready := true
			for _, d := range s.DependsOn {
				j, ok := index[d]
				if !ok {
					return errors.New("a step depends on an unknown step")
				}
				ready = ready && removed[j]
			}
			if ready {
				removed[i] = true
				left--
			}
		}
		if left == before {
			return errors.New("the steps depend on each other in a circle")
		}
	}
	return nil
}

// defaultPlan is used when the model does not produce a valid plan. It reads everything once.
func defaultPlan(orderID string) ([]PlanStep, error) {
	args, err := json.Marshal(map[string]string{"order_id": orderID})
	if err != nil {
		return nil, fmt.Errorf("encode order id: %w", err)
	}
	return []PlanStep{
		{ID: "order", Tool: "get_order", Args: args, State: StepPending},
		{ID: "delivery", Tool: "get_delivery_timeline", Args: args, State: StepPending},
		{ID: "late", Tool: "search_policy", Args: json.RawMessage(`{"topic":"late_delivery"}`), State: StepPending},
		{ID: "missing", Tool: "search_policy", Args: json.RawMessage(`{"topic":"missing_item"}`), State: StepPending},
	}, nil
}

// ready returns up to limit steps that can run now. A step whose dependency failed is skipped.
func ready(steps []PlanStep, limit int) []int {
	state := make(map[string]StepState, len(steps))
	for _, s := range steps {
		state[s.ID] = s.State
	}
	var list []int
	for changed := true; changed; {
		changed = false
		for i := range steps {
			if steps[i].State != StepPending {
				continue
			}
			for _, d := range steps[i].DependsOn {
				if state[d] == StepFailed || state[d] == StepSkipped {
					steps[i].State, state[steps[i].ID] = StepSkipped, StepSkipped
					changed = true
					break
				}
			}
		}
	}
	for i, s := range steps {
		ok := s.State == StepPending && len(list) < limit
		for _, d := range s.DependsOn {
			ok = ok && state[d] == StepDone
		}
		if ok {
			list = append(list, i)
		}
	}
	return list
}
