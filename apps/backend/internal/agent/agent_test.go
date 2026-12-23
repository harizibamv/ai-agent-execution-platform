package agent

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/external"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/fakes"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/llm"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/policy"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/tools"
)

var customer = tools.Caller{TenantID: "t", UserID: "alice", Role: auth.RoleCustomer, OrderID: "ord_1"}

// registry is connected to services that count requests.
func registry(t *testing.T) (r *tools.Registry, requests *int) {
	t.Helper()
	services := fakes.New(fakes.Options{})
	services.AddOrder("t", "ord_1", "alice", 90, "")
	services.AddOrder("t", "ord_2", "bob", 90, "")
	requests = new(int)
	handler := services.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { *requests++; handler.ServeHTTP(w, r) }))
	t.Cleanup(server.Close)
	client := external.NewClient(server.URL, time.Second)
	return tools.NewRegistry(tools.HTTPServices(client), policy.Default()), requests
}

func planStep(id, tool, args string, deps ...string) string {
	d, _ := json.Marshal(append([]string{}, deps...))
	return `{"id":"` + id + `","tool":"` + tool + `","args":` + args + `,"depends_on":` + string(d) + `}`
}

const order, topic = `{"order_id":"ord_1","topic":null}`, `{"order_id":null,"topic":"late_delivery"}`

func TestPlansAreValidated(t *testing.T) {
	r, _ := registry(t)
	nine := strings.TrimSuffix(strings.Repeat(planStep("x", "search_policy", topic)+",", 9), ",")
	cases := map[string]struct{ steps, problem string }{
		"valid":            {planStep("a", "get_order", order) + "," + planStep("b", "search_policy", topic, "a"), ""},
		"empty":            {"", "1 to 8 steps"},
		"too many":         {nine, "1 to 8 steps"},
		"same id":          {planStep("a", "get_order", order) + "," + planStep("a", "get_order", order), "own short id"},
		"unknown tool":     {planStep("a", "drop_table", order), "no such tool"},
		"another order":    {planStep("a", "get_order", `{"order_id":"ord_2"}`), "only read the order"},
		"wrong argument":   {planStep("a", "search_policy", `{"topic":"free_food"}`), "do not match"},
		"extra argument":   {planStep("a", "get_order", `{"order_id":"ord_1","tenant_id":"x"}`), "do not match"},
		"unknown step":     {planStep("a", "get_order", order, "z"), "unknown step"},
		"circle":           {planStep("a", "get_order", order, "b") + "," + planStep("b", "get_order", order, "a"), "circle"},
		"depends on self":  {planStep("a", "get_order", order, "a"), "circle"},
		"args not a value": {planStep("a", "get_order", `[]`), "invalid arguments"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := parsePlan(`{"steps":[`+tc.steps+`]}`, r, customer)
			if tc.problem == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.problem)
		})
	}
	_, err := parsePlan("I think we should...", r, customer)
	require.ErrorContains(t, err, "not valid JSON")
	fallback, err := defaultPlan("ord_1")
	require.NoError(t, err)
	for _, s := range fallback {
		_, denied := r.Authorize(customer, tools.Proposal{Tool: s.Tool, Args: s.Args})
		assert.Nil(t, denied, s.ID)
	}
}

func TestReadyFollowsDependencies(t *testing.T) {
	steps := []PlanStep{
		{ID: "a", State: StepFailed}, {ID: "b", State: StepDone},
		{ID: "c", State: StepPending, DependsOn: []string{"d"}}, {ID: "d", State: StepPending, DependsOn: []string{"a"}},
		{ID: "e", State: StepPending, DependsOn: []string{"b"}}, {ID: "f", State: StepPending, DependsOn: []string{"e"}},
	}
	assert.Equal(t, []int{4}, ready(steps, 4))
	assert.Equal(t, StepSkipped, steps[2].State, "skipping reaches steps further down")
	assert.Equal(t, StepSkipped, steps[3].State)
}

func TestR4_ReadOnlyToolsNeedValidAuthorizedArguments(t *testing.T) {
	r, requests := registry(t)
	operator := customer
	operator.Role = auth.RoleOperator
	cases := []struct {
		name, tool, args, code string
		who                    tools.Caller
	}{
		{"unknown tool", "delete_order", `{}`, tools.CodeUnknownTool, customer},
		{"no arguments", "get_order", `{}`, tools.CodeInvalidArgs, customer},
		{"null", "get_order", `null`, tools.CodeInvalidArgs, customer},
		{"nothing", "get_order", ``, tools.CodeInvalidArgs, customer},
		{"wrong type", "get_order", `{"order_id":7}`, tools.CodeInvalidArgs, customer},
		{"extra field", "get_order", `{"order_id":"ord_1","customer_id":"bob"}`, tools.CodeInvalidArgs, customer},
		{"two values", "get_order", `{"order_id":"ord_1"}{"order_id":"ord_2"}`, tools.CodeInvalidArgs, customer},
		{"unknown topic", "search_policy", `{"topic":"secrets"}`, tools.CodeInvalidArgs, customer},
		{"another order", "get_order", `{"order_id":"ord_2"}`, tools.CodeForbidden, customer},
		{"another order's delivery", "get_delivery_timeline", `{"order_id":"ord_2"}`, tools.CodeForbidden, customer},
		{"role: order", "get_order", `{"order_id":"ord_1"}`, tools.CodeForbidden, operator},
		{"role: delivery", "get_delivery_timeline", `{"order_id":"ord_1"}`, tools.CodeForbidden, operator},
		{"refund: another order", "issue_refund", `{"order_id":"ord_2","reason":"late_delivery","amount_paise":1}`, tools.CodeForbidden, customer},
		{"refund: role", "issue_refund", `{"order_id":"ord_1","reason":"late_delivery","amount_paise":1}`, tools.CodeForbidden, operator},
		{"refund: unknown reason", "issue_refund", `{"order_id":"ord_1","reason":"goodwill","amount_paise":1}`, tools.CodeInvalidArgs, customer},
		{"refund: nothing", "issue_refund", `{"order_id":"ord_1","reason":"late_delivery","amount_paise":0}`, tools.CodeInvalidArgs, customer},
		{"message: too long", "send_message", `{"text":"` + strings.Repeat("x", 1001) + `"}`, tools.CodeInvalidArgs, customer},
		{"message: chosen recipient", "send_message", `{"text":"hi","customer_id":"bob"}`, tools.CodeInvalidArgs, customer},
		{"message: role", "send_message", `{"text":"hi"}`, tools.CodeForbidden, operator},
		{"role: policy", "search_policy", `{"topic":"late_delivery"}`, tools.CodeForbidden, operator},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			call, denied := r.Authorize(tc.who, tools.Proposal{Tool: tc.tool, Args: json.RawMessage(tc.args)})
			require.NotNil(t, denied)
			assert.Equal(t, tc.code, denied.Code)
			_, err := r.Read(t.Context(), call)
			assert.NotNil(t, err, "a refused call cannot be run")
		})
	}
	assert.Zero(t, *requests, "no service was called")
	assert.Empty(t, r.For(auth.RoleOperator))
}

func TestR4_SideEffectsNeedADispatchedRecord(t *testing.T) {
	r, requests := registry(t)
	call, denied := r.Authorize(customer, tools.Proposal{Tool: "issue_refund", Args: json.RawMessage(`{"order_id":"ord_1","reason":"late_delivery","amount_paise":100}`)})
	require.Nil(t, denied)
	_, readErr := r.Read(t.Context(), call)
	assert.NotNil(t, readErr, "it is not a read")
	record := call.Describe(uuid.New())
	for _, state := range []model.ToolCallState{"", model.CallProposed, model.CallDenied, model.CallSucceeded, model.CallFailed} {
		record.State = state
		_, err := r.Settle(t.Context(), call, &record)
		require.Error(t, err, state)
	}
	record.State, record.ArgsHash = model.CallDispatched, model.HashArgs("issue_refund", []byte(`{}`))
	_, err := r.Settle(t.Context(), call, &record)
	require.Error(t, err, "other arguments were dispatched")
	_, err = r.Settle(t.Context(), call, nil)
	require.Error(t, err)
	assert.Zero(t, *requests)
}

// The database repeats this check when the approval is used, see the repository tests.
func TestR5_AgentComparesTheApprovedArguments(t *testing.T) {
	r, requests := registry(t)
	proposal := tools.Proposal{Tool: "issue_refund", Args: json.RawMessage(`{"order_id":"ord_1","reason":"late_delivery","amount_paise":70000}`)}
	call, denied := r.Authorize(customer, proposal)
	require.Nil(t, denied)
	a, err := New(Deps{Provider: llm.Fake{}, Registry: r, Clock: clock.System{}})
	require.NoError(t, err)
	m := &Memory{Pending: &Pending{Proposal: proposal, ID: uuid.New()}}
	approval := &model.Approval{ID: uuid.New(), State: model.ApprovalApproved, ExpiresAt: time.Now().Add(time.Hour)}

	approval.ArgsHash = model.HashArgs("issue_refund", []byte(`{"order_id":"ord_1","reason":"late_delivery","amount_paise":60000}`))
	_, err = a.dispatch(t.Context(), m, call, &repository.Known{Approval: approval})
	require.ErrorContains(t, err, "not the one that was approved")
	assert.Zero(t, *requests)

	record := call.Describe(m.Pending.ID)
	approval.ArgsHash = record.ArgsHash
	c, err := a.dispatch(t.Context(), m, call, &repository.Known{Approval: approval})
	require.NoError(t, err)
	assert.Equal(t, model.CallDispatched, c.Action.Call.State)
	assert.Equal(t, &approval.ID, c.Action.ApprovalID)
}

func TestAnotherCustomersOrderLooksMissing(t *testing.T) {
	r, _ := registry(t)
	who := customer
	who.OrderID = "ord_2" // alice names bob's order when submitting
	for _, tool := range []string{"get_order", "get_delivery_timeline"} {
		call, denied := r.Authorize(who, tools.Proposal{Tool: tool, Args: json.RawMessage(`{"order_id":"ord_2"}`)})
		require.Nil(t, denied)
		_, err := r.Read(t.Context(), call)
		require.NotNil(t, err)
		assert.Equal(t, tools.CodeNotFound, err.Code)
	}
	who.Role = auth.RoleSupportAgent
	call, denied := r.Authorize(who, tools.Proposal{Tool: "get_order", Args: json.RawMessage(`{"order_id":"ord_2"}`)})
	require.Nil(t, denied)
	data, err := r.Read(t.Context(), call)
	require.Nil(t, err, "support agents work for customers")
	assert.NotContains(t, string(data), "bob", "the model does not need to know who the customer is")
}

func TestPromptSectionsStayWithinTheirBudgets(t *testing.T) {
	r, _ := registry(t)
	assert.LessOrEqual(t, llm.EstimateTokens(planPrompt), int64(maxSystemTokens))
	var toolTokens int64
	for _, tool := range r.For(auth.RoleCustomer) {
		toolTokens += llm.EstimateTokens(tool.Name + tool.Description + string(tool.Schema))
	}
	assert.LessOrEqual(t, toolTokens, int64(maxToolTokens))

	m := &Memory{Planned: true, Plan: []PlanStep{{Tool: "get_order", State: StepDone}}}
	big, err := json.Marshal(strings.Repeat("<", 2_500))
	require.NoError(t, err)
	for range 15 {
		m.Results = append(m.Results, Result{Tool: "get_order", Data: big})
	}
	m.Results = append(m.Results, Result{Tool: "newest", Data: json.RawMessage(`"keep me"`)})
	run := &model.Run{Execution: model.Execution{Input: model.Input{OrderID: "ord_1", Message: strings.Repeat("x", 3*MaxMessageTokens-2)}}}
	sections, err := buildContext(run, m)
	require.NoError(t, err)
	request := &llm.Request{System: systemPrompt, Tools: r.For(auth.RoleCustomer), Sections: sections}
	n, err := llm.Fake{}.CountInput(t.Context(), request)
	require.NoError(t, err)
	assert.LessOrEqual(t, n, int64(maxInputTokens))
	assert.Contains(t, request.Render(), "keep me", "the newest result survives")
}

func TestFullMemoryFitsInACheckpoint(t *testing.T) {
	m := &Memory{Planned: true}
	big, err := json.Marshal(strings.Repeat("x", 5_900))
	require.NoError(t, err)
	for range 40 {
		m.Results = append(m.Results, Result{Tool: "get_order", Args: json.RawMessage(`{"order_id":"ord_1"}`), Data: big})
	}
	c, err := next(m, StepAct, false)
	require.NoError(t, err)
	assert.Less(t, len(c.Checkpoint), model.MaxCheckpointBytes)
}
