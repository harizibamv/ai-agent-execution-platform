//go:build integration

package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/agent"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/external"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/fakes"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/llm"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/runner"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

// scripted answers like the fake model, except where reply returns something.
type scripted struct {
	llm.Fake
	calls int
	reply func(call int, r *llm.Request) (*llm.Response, error)
}

func (s *scripted) Complete(ctx context.Context, r *llm.Request) (*llm.Response, error) {
	s.calls++
	if s.reply != nil {
		if res, err := s.reply(s.calls, r); res != nil || err != nil {
			return res, err
		}
	}
	return s.Fake.Complete(ctx, r)
}

type harness struct {
	t      *testing.T
	db     *apptest.DB
	client *external.Client

	services *fakes.Services
}

func newHarness(t *testing.T, opts fakes.Options) *harness {
	services := fakes.New(opts)
	services.AddOrder(apptest.TenantA, "ord_1", "alice", 20, "") // too little for a refund
	server := httptest.NewServer(services.Handler())
	t.Cleanup(server.Close)
	return &harness{t: t, db: apptest.NewDB(t), client: external.NewClient(server.URL, time.Second), services: services}
}

func (h *harness) run(p llm.Provider, e *model.Execution, change ...func(*runner.Config)) *model.Execution {
	h.t.Helper()
	a, err := agent.New(agent.Deps{
		Provider: p, Registry: h.registry(), Actions: repository.NewActionRepository(h.db.App), Clock: clock.System{}, IDs: idgen.V7{}, ApprovalTTL: 24 * time.Hour,
	})
	require.NoError(h.t, err)
	cfg := runner.Config{Owner: uuid.NewString(), LeaseTTL: 15 * time.Second, RenewEvery: 5 * time.Second, RetryDelay: time.Millisecond}
	for _, c := range change {
		c(&cfg)
	}
	log := zerolog.Nop()
	repo := repository.NewRunRepository(h.db.App, clock.System{}, idgen.V7{}).ReservingFor(a.CallBudget())
	_ = runner.New(cfg, repo, a, telemetry.NewMetrics(), &log).Handle(h.t.Context(), e.TenantID, e.ID)
	return apptest.Reload(h.t, h.db, e)
}

func text(s string) (*llm.Response, error) {
	return &llm.Response{Text: s, Usage: llm.Usage{Input: 100, Output: 10}}, nil
}

func call(tool, args string) (*llm.Response, error) {
	return &llm.Response{ToolCall: &llm.ToolCall{Name: tool, Args: json.RawMessage(args)}, Usage: llm.Usage{Input: 100, Output: 10}}, nil
}

func TestLateOrderIsAnswered(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{})
	got := h.run(llm.Fake{}, apptest.Submit(t, h.db))
	require.Equal(t, model.StateCompleted, got.State, got.ErrorCode)
	assert.Contains(t, string(got.Result), "20 minutes late")
	assert.Equal(t, []string{
		"execution.queued", "execution.started", "plan.created", "step.completed",
		"tool.succeeded", "tool.succeeded", "step.completed", // order and policy, together
		"tool.succeeded", "step.completed", // delivery, which depends on the order
		"step.completed", "execution.completed",
	}, h.db.Events(t, got.ID))
	assert.Equal(t, 2, got.ModelCalls)
	sum := h.db.Strings(t, "SELECT sum(input_tokens + output_tokens)::text || ' ' || sum(cost_nano_usd) FROM llm_calls WHERE execution_id = $1", got.ID)[0]
	recorded, err := json.Marshal([]int64{got.Used.Tokens, got.Used.CostNanoUSD})
	require.NoError(t, err)
	assert.Equal(t, strings.Trim(strings.Replace(string(recorded), ",", " ", 1), "[]"), sum, "the cost record adds up")
	assert.Positive(t, got.Used.CostNanoUSD)
}

func TestFlakyServicesAreRetried(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{FailureRate: 0.2, Seed: 7})
	for range 5 {
		assert.Equal(t, model.StateCompleted, h.run(llm.Fake{}, apptest.Submit(t, h.db)).State)
	}
}

func TestDeadServicesStillGiveAnAnswer(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{FailureRate: 1})
	got := h.run(llm.Fake{}, apptest.Submit(t, h.db))
	assert.Equal(t, model.StateCompleted, got.State)
	assert.Contains(t, h.db.Events(t, got.ID), "tool.failed")
	assert.NotContains(t, string(got.Result), "late.", "nothing is claimed that no tool confirmed")
}

func TestInvalidPlanIsCorrectedOnceThenReplaced(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{})
	for bad, source := range map[int]string{1: "model", 2: "default"} {
		p := &scripted{reply: func(n int, r *llm.Request) (*llm.Response, error) {
			if n == 2 {
				assert.Contains(t, r.Render(), "not valid JSON", "the model is told what was wrong")
			}
			if n <= bad {
				return text("Sure! Here is my plan")
			}
			return nil, nil
		}}
		got := h.run(p, apptest.Submit(t, h.db))
		assert.Equal(t, model.StateCompleted, got.State)
		assert.Equal(t, []string{source}, h.db.Strings(t, "SELECT data->>'source' FROM execution_events WHERE type = 'plan.created' AND execution_id = $1", got.ID))
	}
}

func TestR2_ModelRepliesCannotSetTheState(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{})
	for _, claim := range []string{`{"state":"FAILED"}`, `{"state":"RUNNING","error_code":"X"}`, "CANCELLED"} {
		got := h.run(&scripted{reply: func(_ int, r *llm.Request) (*llm.Response, error) {
			if r.Purpose == llm.PurposeAct {
				return text(claim)
			}
			return nil, nil
		}}, apptest.Submit(t, h.db))
		assert.Equal(t, model.StateCompleted, got.State)
		assert.Empty(t, got.ErrorCode)
		var result map[string]string
		require.NoError(t, json.Unmarshal(got.Result, &result))
		assert.Equal(t, map[string]string{"reply": claim}, result, "it is only text")
	}
	got := h.run(&scripted{reply: func(_ int, r *llm.Request) (*llm.Response, error) {
		if r.Purpose == llm.PurposeAct {
			return call("set_state", `{"state":"COMPLETED"}`)
		}
		return nil, nil
	}}, apptest.Submit(t, h.db))
	assert.Equal(t, model.StateFailed, got.State)
	assert.Equal(t, "STEP_FAILED", got.ErrorCode, "three refused proposals in a row end the run")
}

func TestR6_StepLimitStopsAModelThatNeverFinishes(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{})
	p := &scripted{reply: func(_ int, r *llm.Request) (*llm.Response, error) {
		if r.Purpose == llm.PurposeAct {
			return call("search_policy", `{"topic":"late_delivery"}`)
		}
		return nil, nil
	}}
	got := h.run(p, apptest.Submit(t, h.db, func(e *model.Execution) { e.Limits.MaxSteps = 5 }))
	assert.Equal(t, model.StateFailed, got.State)
	assert.Equal(t, "STEP_LIMIT_EXCEEDED", got.ErrorCode)
	assert.Equal(t, 5, p.calls)
}

func TestR6_TokenAndCostLimitsHoldBeforeEachCall(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{})
	price, err := llm.PriceOf(llm.FakeModel)
	require.NoError(t, err)
	limits := map[string]func(*model.Limits){
		"TOKEN_LIMIT_EXCEEDED": func(l *model.Limits) { l.MaxTokens = 12_000 },
		"COST_LIMIT_EXCEEDED":  func(l *model.Limits) { l.MaxCostNanoUSD = 60_000_000 }, // $0.06
	}
	for code, set := range limits {
		// The model uses everything that it is allowed to, and never finishes.
		p := &scripted{}
		p.reply = func(_ int, r *llm.Request) (*llm.Response, error) {
			input, err := p.CountInput(t.Context(), r)
			if err != nil || r.Purpose == llm.PurposePlan {
				return nil, err
			}
			res, err := call("search_policy", `{"topic":"late_delivery"}`)
			res.Usage = llm.Usage{CacheWrite: input, Output: r.MaxOutput}
			return res, err
		}
		got := h.run(p, apptest.Submit(t, h.db, func(e *model.Execution) { set(&e.Limits) }))
		assert.Equal(t, model.StateFailed, got.State)
		assert.Equal(t, code, got.ErrorCode)
		assert.LessOrEqual(t, got.Used.Tokens, got.Limits.MaxTokens)
		assert.LessOrEqual(t, got.Used.CostNanoUSD, got.Limits.MaxCostNanoUSD)
		assert.Greater(t, p.calls, 1)
		assert.Positive(t, price.Output)
	}
}

func TestR6_ReportedOveruseStopsTheRun(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{})
	p := &scripted{reply: func(int, *llm.Request) (*llm.Response, error) {
		return &llm.Response{Problem: "x", Usage: llm.Usage{Output: 10_000_000}}, nil
	}}
	got := h.run(p, apptest.Submit(t, h.db))
	assert.Equal(t, model.StateFailed, got.State)
	assert.Equal(t, 1, p.calls, "there is no second call")
	assert.EqualValues(t, 10_000_000, got.Used.Tokens, "the record shows what was really used")
}

func TestR6_LostCallsCountWithTheirReservation(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{})
	price, err := llm.PriceOf(llm.FakeModel)
	require.NoError(t, err)
	budget := agent.CallBudget(price)

	timeout := h.run(&scripted{reply: func(n int, _ *llm.Request) (*llm.Response, error) {
		if n == 1 {
			return nil, &llm.Error{Kind: llm.ErrorUnknown}
		}
		return nil, nil
	}}, apptest.Submit(t, h.db))
	assert.Equal(t, model.StateCompleted, timeout.State)
	assert.Greater(t, timeout.Used.Tokens, budget.Tokens)
	assert.Equal(t, 3, timeout.ModelCalls)

	rejected := h.run(&scripted{reply: func(n int, _ *llm.Request) (*llm.Response, error) {
		if n == 1 {
			return nil, &llm.Error{Kind: llm.ErrorRejected}
		}
		return nil, nil
	}}, apptest.Submit(t, h.db))
	assert.Less(t, rejected.Used.Tokens, budget.Tokens, "a rejected call was not billed")

	// The worker dies after the model answered and before the commit.
	e := apptest.Submit(t, h.db)
	h.run(llm.Fake{}, e, func(c *runner.Config) {
		c.Fault = func(p runner.Point) error {
			if p == runner.PointBeforeCommit {
				return context.Canceled
			}
			return nil
		}
	})
	h.db.ExpireLease(t, e.ID)
	_, err = repository.NewRecoveryRepository(h.db.System, clock.System{}, idgen.V7{}).RecoverExpired(t.Context(), 10)
	require.NoError(t, err)
	assert.Equal(t, budget, apptest.Reload(t, h.db, e).Used, "crashes cannot hide usage")
	assert.Equal(t, model.StateCompleted, h.run(llm.Fake{}, e).State)
}

// Lost calls cost their whole reservation. The records of a run must add up to its usage in every case.
func TestLostCallsAreInTheCostRecord(t *testing.T) {
	t.Parallel()
	h := newHarness(t, fakes.Options{})
	e := apptest.Submit(t, h.db)
	h.run(llm.Fake{}, e, func(c *runner.Config) { // the worker dies after the model answered, before the commit
		c.Fault = func(p runner.Point) error {
			if p == runner.PointBeforeCommit {
				return errors.New("crash")
			}
			return nil
		}
	})
	h.takeover(e)
	got := h.run(&scripted{reply: func(n int, _ *llm.Request) (*llm.Response, error) {
		if n == 1 {
			return nil, errors.New("connection reset") // it is unknown whether the call was made
		}
		return nil, nil
	}}, e)
	require.Equal(t, model.StateCompleted, got.State, got.ErrorCode)
	row := h.db.Strings(t, `SELECT concat_ws(' ', count(*), sum(input_tokens + cache_read_tokens + cache_write_tokens + output_tokens), sum(cost_nano_usd),
		count(*) FILTER (WHERE purpose = 'lost')) FROM llm_calls WHERE execution_id = $1`, e.ID)
	assert.Equal(t, []string{fmt.Sprintf("%d %d %d 2", got.ModelCalls, got.Used.Tokens, got.Used.CostNanoUSD)}, row)
}

func TestOneTraceCoversCrashAndApproval(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	h := newRefundHarness(t, fakes.Options{})
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	e := apptest.Submit(t, h.db, forOrder("ord_90"), func(e *model.Execution) { e.Traceparent = "00-" + traceID + "-00f067aa0ba902b7-01" })
	h.run(llm.Fake{}, e, func(c *runner.Config) {
		c.Fault = func(p runner.Point) error {
			if p == runner.PointAfterCommit {
				return errors.New("crash")
			}
			return nil
		}
	})
	h.takeover(e)
	require.Equal(t, model.StateWaitingForApproval, h.run(llm.Fake{}, e).State)
	h.decide(e, true)
	require.Equal(t, model.StateCompleted, h.run(llm.Fake{}, e).State)

	names := map[string]int{}
	for _, s := range recorder.Ended() {
		if s.SpanContext().TraceID().String() == traceID {
			names[s.Name()]++
			for _, a := range s.Attributes() {
				assert.NotContains(t, a.Value.String(), "late", "customer text does not belong in a trace")
			}
		}
	}
	assert.Equal(t, 3, names["run"], "one for each worker that held the run")
	for _, name := range []string{"step plan", "step act", "step dispatch", "step settle", "model plan", "model act", "tool get_order", "tool issue_refund"} {
		assert.Positive(t, names[name], "%s in %v", name, names)
	}
}
