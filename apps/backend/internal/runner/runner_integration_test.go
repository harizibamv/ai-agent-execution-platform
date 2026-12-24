//go:build integration

package runner_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/job"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/runner"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/service"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

// script is an agent that does a fixed number of steps and stores its progress in the checkpoint.
type script struct {
	steps  int
	before func(ctx context.Context, run *model.Run) error // called at the start of every step
}

type progress struct {
	Done []int `json:"done"`
}

func (s script) Step(ctx context.Context, run *model.Run) (*model.Commit, error) {
	if s.before != nil {
		if err := s.before(ctx, run); err != nil {
			return nil, err
		}
	}
	var p progress
	if len(run.Checkpoint) > 0 {
		if err := json.Unmarshal(run.Checkpoint, &p); err != nil {
			return nil, err
		}
	}
	p.Done = append(p.Done, len(p.Done)+1)
	data, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	c := &model.Commit{State: model.StateRunning, Step: &model.Step{Kind: "scripted"}, Checkpoint: data}
	if len(p.Done) == s.steps {
		c.State, c.Result = model.StateCompleted, data
	}
	return c, nil
}

type harness struct {
	t       *testing.T
	db      *apptest.DB
	metrics *telemetry.Metrics
}

func newHarness(t *testing.T) *harness {
	return &harness{t: t, db: apptest.NewDB(t), metrics: telemetry.NewMetrics()}
}

func (h *harness) runner(agent runner.Agent, change ...func(*runner.Config)) *runner.Runner {
	log := zerolog.Nop()
	cfg := runner.Config{Owner: uuid.NewString(), LeaseTTL: 15 * time.Second, RenewEvery: 5 * time.Second, RetryDelay: time.Millisecond}
	for _, c := range change {
		c(&cfg)
	}
	return runner.New(cfg, repository.NewRunRepository(h.db.App, clock.System{}, idgen.V7{}), agent, h.metrics, &log)
}

func (h *harness) handle(r *runner.Runner, e *model.Execution) error {
	return r.Handle(h.t.Context(), e.TenantID, e.ID)
}

// takeover does what the scheduler does when a worker has been silent for a whole lease.
func (h *harness) takeover(e *model.Execution) {
	h.t.Helper()
	h.db.ExpireLease(h.t, e.ID)
	_, err := repository.NewRecoveryRepository(h.db.System, clock.System{}, idgen.V7{}).RecoverExpired(h.t.Context(), 10)
	require.NoError(h.t, err)
}

func (h *harness) steps(e *model.Execution) []string {
	return h.db.Strings(h.t, "SELECT seq || ':' || state FROM execution_steps WHERE execution_id = $1 ORDER BY seq", e.ID)
}

func TestRunCompletesStepByStep(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	e := apptest.Submit(t, h.db)
	require.NoError(t, h.handle(h.runner(script{steps: 3}), e))
	got := apptest.Reload(t, h.db, e)
	assert.Equal(t, model.StateCompleted, got.State)
	assert.JSONEq(t, `{"done":[1,2,3]}`, string(got.Result))
	assert.Equal(t, []string{"1:DONE", "2:DONE", "3:DONE"}, h.steps(e))
	assert.Equal(t, []string{"execution.queued", "execution.started", "step.completed", "step.completed", "step.completed", "execution.completed"}, h.db.Events(t, e.ID))
}

func TestDuplicateMessagesDoNothing(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	e := apptest.Submit(t, h.db)
	r := h.runner(script{steps: 3})
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() { assert.NoError(t, h.handle(r, e)) })
	}
	wg.Wait()
	require.NoError(t, h.handle(r, e), "a message that arrives after the end")
	assert.Len(t, h.steps(e), 3)
}

// Crashes at every fault point in turn. Another worker must reach the same result, with no step
// committed twice and none missing.
func TestResumeAfterACrashAtEveryPoint(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	crash := errors.New("crash")
	crashAt := func(n int) (hits *int, f func(runner.Point) error) {
		hits = new(int)
		return hits, func(runner.Point) error {
			if *hits++; *hits == n {
				return crash
			}
			return nil
		}
	}
	total, count := crashAt(0)
	require.NoError(t, h.handle(h.runner(script{steps: 3}, func(c *runner.Config) { c.Fault = count }), apptest.Submit(t, h.db)))
	require.Equal(t, 7, *total, "one claim, and before and after each of three commits")

	for n := 1; n <= *total; n++ {
		e := apptest.Submit(t, h.db)
		_, fault := crashAt(n)
		require.ErrorIs(t, h.handle(h.runner(script{steps: 3}, func(c *runner.Config) { c.Fault = fault }), e), crash)
		h.takeover(e)
		require.NoError(t, h.handle(h.runner(script{steps: 3}), e))
		got := apptest.Reload(t, h.db, e)
		assert.Equal(t, model.StateCompleted, got.State, "crash at point %d", n)
		assert.JSONEq(t, `{"done":[1,2,3]}`, string(got.Result), "crash at point %d", n)
		assert.Equal(t, []string{"1:DONE", "2:DONE", "3:DONE"}, h.steps(e), "crash at point %d", n)
		h.db.Events(t, e.ID)
	}
}

func TestR3_PausedWorkerWakesUpAndIsRejected(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	e := apptest.Submit(t, h.db)
	paused, wake := make(chan struct{}), make(chan struct{})
	slow := h.runner(script{steps: 3, before: func(_ context.Context, run *model.Run) error {
		if run.Steps == 1 {
			close(paused)
			<-wake
		}
		return nil
	}})
	result := make(chan error, 1)
	go func() { result <- h.handle(slow, e) }()
	<-paused
	h.takeover(e)
	require.NoError(t, h.handle(h.runner(script{steps: 3}), e))
	before, events := apptest.Reload(t, h.db, e), h.db.Events(t, e.ID)
	require.Equal(t, model.StateCompleted, before.State)

	close(wake)
	require.NoError(t, <-result, "losing the run is normal, so the message is acknowledged")
	assert.Equal(t, before, apptest.Reload(t, h.db, e))
	assert.Equal(t, events, h.db.Events(t, e.ID))
	assert.InDelta(t, 1, testutil.ToFloat64(h.metrics.FencingRejections), 0)
}

func TestRenewalCancelsWorkOnALostRun(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	e := apptest.Submit(t, h.db)
	started := make(chan struct{})
	r := h.runner(script{steps: 1, before: func(ctx context.Context, _ *model.Run) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}})
	result := make(chan error, 1)
	go func() { result <- h.handle(r, e) }()
	<-started
	h.takeover(e)
	r.RenewLeases(t.Context())
	require.NoError(t, <-result)
	assert.Equal(t, model.StateQueued, apptest.Reload(t, h.db, e).State)
	assert.Empty(t, h.steps(e))
}

func TestThreeFailedStepsInARowEndTheRun(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	fail := func(calls ...int) func(context.Context, *model.Run) error {
		n := 0
		return func(context.Context, *model.Run) error {
			n++
			for _, c := range calls {
				if n == c {
					if n%2 == 0 {
						panic("bug in a tool")
					}
					return errors.New("secret detail")
				}
			}
			return nil
		}
	}
	bad := apptest.Submit(t, h.db)
	require.NoError(t, h.handle(h.runner(script{steps: 3, before: fail(2, 3, 4)}), bad))
	got := apptest.Reload(t, h.db, bad)
	assert.Equal(t, model.StateFailed, got.State)
	assert.Equal(t, "STEP_FAILED", got.ErrorCode)
	assert.Equal(t, []string{"1:DONE", "2:FAILED", "3:FAILED", "4:FAILED"}, h.steps(bad))
	assert.NotContains(t, strings.Join(h.db.Strings(t, "SELECT data::text FROM execution_events"), ""), "secret")

	good := apptest.Submit(t, h.db)
	require.NoError(t, h.handle(h.runner(script{steps: 3, before: fail(1, 2, 4, 5)}), good))
	assert.Equal(t, model.StateCompleted, apptest.Reload(t, h.db, good).State, "a success starts the count again")
}

func TestOversizedCheckpointIsAFailedStep(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	e := apptest.Submit(t, h.db)
	big, err := json.Marshal(strings.Repeat("x", model.MaxCheckpointBytes))
	require.NoError(t, err)
	agent := agentFunc(func(context.Context, *model.Run) (*model.Commit, error) {
		return &model.Commit{State: model.StateRunning, Step: &model.Step{Kind: "big"}, Checkpoint: big}, nil
	})
	require.NoError(t, h.handle(h.runner(agent), e))
	assert.Equal(t, model.StateFailed, apptest.Reload(t, h.db, e).State)
}

type agentFunc func(context.Context, *model.Run) (*model.Commit, error)

func (f agentFunc) Step(ctx context.Context, run *model.Run) (*model.Commit, error) {
	return f(ctx, run)
}

func TestR6_ActiveTimeLimitStopsTheRun(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	e := apptest.Submit(t, h.db, func(e *model.Execution) { e.Limits.MaxActiveSeconds = 1 })
	require.NoError(t, h.handle(h.runner(script{steps: 2, before: func(ctx context.Context, _ *model.Run) error {
		<-ctx.Done() // the deadline is the only thing that ends this step
		return ctx.Err()
	}}), e))
	got := apptest.Reload(t, h.db, e)
	assert.Equal(t, model.StateTimedOut, got.State)
	assert.Equal(t, "ACTIVE_TIME_EXCEEDED", got.ErrorCode)
}

func TestStopRequestsTakeEffectBetweenSteps(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	for flag, want := range map[string]model.State{"cancel_requested": model.StateCancelled, "pause_requested": model.StatePaused} {
		e := apptest.Submit(t, h.db)
		require.NoError(t, h.handle(h.runner(script{steps: 3, before: func(_ context.Context, run *model.Run) error {
			if run.Steps == 1 {
				h.db.Exec(t, "UPDATE executions SET "+flag+" = true WHERE id = $1", e.ID)
			}
			return nil
		}}), e))
		assert.Equal(t, want, apptest.Reload(t, h.db, e).State)
		assert.Len(t, h.steps(e), 2, "the current step is finished and kept")
	}
}

func TestDrainReturnsTheRunToTheQueue(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	client := apptest.NewRedis(t)
	log := zerolog.Nop()
	e := apptest.Submit(t, h.db)
	h.db.Exec(t, "DELETE FROM outbox")
	require.NoError(t, job.NewPublisher(client).Publish(t.Context(), dispatch(t, e)))

	inStep, finish := make(chan struct{}), make(chan struct{})
	r := h.runner(script{steps: 3, before: func(_ context.Context, run *model.Run) error {
		if run.Steps == 0 {
			close(inStep)
			<-finish
		}
		return nil
	}})
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- r.Run(ctx, job.NewConsumer(client, 5, 10*time.Second, &log)) }()
	<-inStep
	stop()
	require.Eventually(t, r.Draining, 5*time.Second, time.Millisecond)
	close(finish)
	require.NoError(t, <-stopped)

	assert.Equal(t, model.StateQueued, apptest.Reload(t, h.db, e).State)
	assert.Equal(t, []string{"1:DONE"}, h.steps(e), "the current step was finished first")
	assert.Equal(t, []string{"1"}, h.db.Strings(t, "SELECT count(*)::text FROM outbox"), "another worker will be told at once")
	require.NoError(t, h.handle(h.runner(script{steps: 3}), e))
	assert.Equal(t, model.StateCompleted, apptest.Reload(t, h.db, e).State)
}

func dispatch(t *testing.T, e *model.Execution) model.OutboxMessage {
	t.Helper()
	payload, err := json.Marshal(model.DispatchPayload{TenantID: e.TenantID, ExecutionID: e.ID})
	require.NoError(t, err)
	return model.OutboxMessage{ID: uuid.New(), TenantID: e.TenantID, Kind: model.OutboxDispatch, Payload: payload}
}

// Submission, outbox, scheduler, Redis and two workers together.
func TestQueuedRunsReachAWorker(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	client := apptest.NewRedis(t)
	log := zerolog.Nop()
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop()
	var steps atomic.Int32
	for range 2 {
		r := h.runner(script{steps: 3, before: func(context.Context, *model.Run) error { steps.Add(1); return nil }})
		wg.Go(func() { assert.NoError(t, r.Run(ctx, job.NewConsumer(client, 10, 10*time.Second, &log))) })
	}
	scheduler := service.NewScheduler(h.db.Config.Scheduler,
		repository.NewOutboxRepository(h.db.System), repository.NewMaintenanceRepository(h.db.System),
		repository.NewRecoveryRepository(h.db.System, clock.System{}, idgen.V7{}),
		repository.NewUsageRepository(h.db.System, clock.System{}), job.NewPublisher(client), nil, clock.System{}, h.metrics, &log)
	wg.Go(func() { assert.NoError(t, scheduler.Run(ctx)) })

	const n = 30
	for range n {
		apptest.Submit(t, h.db)
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var done int
		assert.NoError(c, h.db.Owner.Pool.QueryRow(t.Context(), "SELECT count(*) FROM executions WHERE state = 'COMPLETED'").Scan(&done))
		assert.Equal(c, n, done, fmt.Sprint(h.db.Strings(t, "SELECT DISTINCT state FROM executions")))
	}, 20*time.Second, 50*time.Millisecond)
	assert.EqualValues(t, 3*n, steps.Load(), "no step ran twice")
}
