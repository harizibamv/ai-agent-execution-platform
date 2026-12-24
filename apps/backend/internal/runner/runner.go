// Package runner drives runs through their steps. It decides when a run starts, stops and fails; the agent
// only does the work of one step.
package runner

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
)

// Agent does one step and returns what to store. It must not write run data itself: every step is exactly
// one commit, so after a crash the step is simply done again from the last checkpoint.
type Agent interface {
	Step(ctx context.Context, run *model.Run) (*model.Commit, error)
}

// Consumer delivers messages to handle until ctx is cancelled, and returns when all calls have ended.
type Consumer func(ctx context.Context, handle Handler) error

type Handler = func(ctx context.Context, tenantID string, id uuid.UUID) error

// Point is a place where tests can simulate a crash.
type Point string

const (
	PointClaimed      Point = "claimed"
	PointBeforeCommit Point = "before_commit"
	PointAfterCommit  Point = "after_commit"
)

type Config struct {
	Owner      string // unique for each process
	LeaseTTL   time.Duration
	RenewEvery time.Duration
	RetryDelay time.Duration     // first wait after a failed step or commit; it doubles
	Notify     func(uuid.UUID)   // called after each change of a run; may be nil
	Fault      func(Point) error // tests only: an error stops the worker as a crash would
}

const (
	maxFailures = 3
	// After this many failed attempts to learn an action's outcome, the scheduler takes over.
	maxSettleFailures = 5
	maxCommitAttempts = 6
	// A side effect in flight is settled even if the run has no time left.
	minToolTime = 30 * time.Second
)

type Runner struct {
	cfg     Config
	runs    *repository.RunRepository
	agent   Agent
	metrics *telemetry.Metrics
	log     *zerolog.Logger

	draining atomic.Bool
	mu       sync.Mutex
	held     map[uuid.UUID]*hold
}

type hold struct {
	lease    model.Lease
	validity time.Time // when the lease ends if no renewal succeeds, by this process's clock
	cancel   context.CancelCauseFunc
}

func New(cfg Config, runs *repository.RunRepository, agent Agent, metrics *telemetry.Metrics, log *zerolog.Logger) *Runner {
	return &Runner{cfg: cfg, runs: runs, agent: agent, metrics: metrics, log: log, held: make(map[uuid.UUID]*hold)}
}

// Run handles messages until ctx is cancelled. It then lets every run finish its current step, returns the
// runs to the queue, and keeps renewing leases until that is done.
func (r *Runner) Run(ctx context.Context, consume Consumer) error {
	stopDrain := context.AfterFunc(ctx, func() { r.draining.Store(true) })
	defer stopDrain()
	renewCtx, stopRenewing := context.WithCancel(context.WithoutCancel(ctx))
	var wg sync.WaitGroup
	wg.Go(func() {
		ticker := time.NewTicker(r.cfg.RenewEvery)
		defer ticker.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				r.RenewLeases(renewCtx)
			}
		}
	})
	err := consume(ctx, r.Handle)
	stopRenewing()
	wg.Wait()
	return err
}

func (r *Runner) Draining() bool { return r.draining.Load() }

// RenewLeases extends all leases in one statement and stops work on the runs that were lost.
func (r *Runner) RenewLeases(ctx context.Context) {
	r.mu.Lock()
	leases := make([]model.Lease, 0, len(r.held))
	for _, h := range r.held {
		leases = append(leases, h.lease)
	}
	r.mu.Unlock()
	if len(leases) == 0 {
		return
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, r.cfg.RenewEvery)
	defer cancel()
	ids, err := r.runs.Renew(ctx, r.cfg.Owner, leases, r.cfg.LeaseTTL)
	if err != nil {
		r.log.Error().Err(err).Int("runs", len(leases)).Msg("could not renew leases")
	}
	renewed := make(map[uuid.UUID]bool, len(ids))
	for _, id := range ids {
		renewed[id] = true
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	for _, l := range leases {
		h, ok := r.held[l.ExecutionID]
		switch {
		case !ok || h.lease != l: // the run ended while the statement ran
		case renewed[l.ExecutionID]:
			h.validity = start.Add(r.cfg.LeaseTTL)
		case err == nil || time.Now().After(h.validity):
			h.cancel(repository.ErrLeaseLost)
		}
	}
}

// Handle claims a run and works on it until it ends, waits for someone, or is lost. Messages only say that
// a run is ready, so a duplicate, late or forged one finds nothing to claim.
func (r *Runner) Handle(ctx context.Context, tenantID string, id uuid.UUID) error {
	// The database lease decides how long this worker may continue. The message's own deadline must not,
	// because Asynq also ends it when Redis is unreachable.
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancel(nil)
	start := time.Now()
	run, err := r.runs.Claim(ctx, tenantID, id, r.cfg.Owner, r.cfg.LeaseTTL)
	if errors.Is(err, repository.ErrNotClaimable) {
		return nil
	}
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.held[id] = &hold{lease: run.Lease(), validity: start.Add(r.cfg.LeaseTTL), cancel: cancel}
	r.mu.Unlock()
	r.metrics.RunsHeld.Inc()
	r.notify(id)
	r.metrics.QueueDelay.Observe(run.QueuedFor.Seconds())
	// Continue the trace of the request that submitted the run, so that the work of every worker that held
	// it, before and after a crash or an approval, is in one trace.
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": run.Traceparent})
	ctx, span := tracer.Start(ctx, "run", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
		attribute.String("execution_id", id.String()), attribute.String("tenant_id", tenantID), attribute.Int64("lease_token", run.LeaseToken)))
	defer span.End()
	defer func() {
		r.mu.Lock()
		delete(r.held, id)
		r.mu.Unlock()
		r.metrics.RunsHeld.Dec()
	}()

	log := r.log.With().Str("tenant_id", tenantID).Stringer("execution_id", id).
		Str("trace_id", span.SpanContext().TraceID().String()).Logger()
	if err = r.fault(PointClaimed); err != nil {
		return err
	}
	for run.State.Held() {
		if err = r.advance(ctx, run, &log); err != nil {
			if errors.Is(err, repository.ErrLeaseLost) || errors.Is(context.Cause(ctx), repository.ErrLeaseLost) {
				r.metrics.FencingRejections.Inc()
				log.Warn().Msg("lease lost; another worker continues this run")
				return nil
			}
			return err
		}
	}
	if run.State.Terminal() {
		r.metrics.RunsFinished.WithLabelValues(string(run.State)).Inc()
		r.metrics.RunDuration.WithLabelValues(string(run.State)).Observe(run.UpdatedAt.Sub(run.CreatedAt).Seconds())
	}
	log.Info().Str("state", string(run.State)).Str("error_code", run.ErrorCode).Int("steps", run.Steps).Msg("run released")
	return nil
}

var tracer = otel.Tracer(config.ServiceName)

// count records what a stored commit did.
func (r *Runner) count(c *model.Commit) {
	for i := range c.Calls {
		call := &c.Calls[i]
		for kind, n := range map[string]int64{"input": call.Input, "cache_read": call.CacheRead, "cache_write": call.CacheWrite, "output": call.Output} {
			r.metrics.ModelTokens.WithLabelValues(kind).Add(float64(n))
		}
		r.metrics.ModelCost.Add(float64(call.Cost) / 1e9)
		r.metrics.ModelDuration.WithLabelValues(call.Purpose).Observe(call.Latency.Seconds())
	}
	if c.LostCall {
		r.metrics.ModelCallsLost.Inc()
	}
	if c.Action != nil {
		r.metrics.ToolCalls.WithLabelValues(c.Action.Call.Tool, strings.ToLower(string(c.Action.Call.State))).Inc()
	}
}

func (r *Runner) notify(id uuid.UUID) {
	if r.cfg.Notify != nil {
		r.cfg.Notify(id)
	}
}

func (r *Runner) fault(p Point) error {
	if r.cfg.Fault == nil {
		return nil
	}
	return r.cfg.Fault(p)
}

// stop returns the commit that ends or releases the run between two steps, or nil to continue.
func (r *Runner) stop(run *model.Run) *model.Commit {
	if run.OpenOperation != nil {
		switch {
		case run.Failures >= maxSettleFailures:
			return &model.Commit{State: model.StateFailed, ErrorCode: model.ErrorUnresolved}
		case r.draining.Load() && run.Failures > 0:
			return &model.Commit{State: model.StateQueued} // the next worker continues
		}
		return nil // an action is in flight and must be settled before anything else
	}
	switch {
	case run.CancelRequested:
		return &model.Commit{State: model.StateCancelled}
	case run.Failures >= maxFailures:
		return &model.Commit{State: model.StateFailed, ErrorCode: model.ErrorStepFailed}
	case run.ActiveTime >= time.Duration(run.Limits.MaxActiveSeconds)*time.Second:
		return &model.Commit{State: model.StateTimedOut, ErrorCode: model.ErrorActiveTimeExceeded}
	case run.PauseRequested:
		return &model.Commit{State: model.StatePaused}
	case r.draining.Load():
		return &model.Commit{State: model.StateQueued}
	}
	return nil
}

// advance does and commits one step, or stops the run.
func (r *Runner) advance(ctx context.Context, run *model.Run, log *zerolog.Logger) error {
	if c := r.stop(run); c != nil {
		return r.commit(ctx, run, c)
	}
	remaining := time.Duration(run.Limits.MaxActiveSeconds)*time.Second - run.ActiveTime
	if run.OpenOperation != nil {
		remaining = max(remaining, minToolTime)
	}
	stepCtx, cancel := context.WithTimeout(ctx, remaining)
	defer cancel()
	stepCtx, span := tracer.Start(stepCtx, "step", trace.WithAttributes(attribute.Int("step", run.Steps+1)))
	defer span.End()
	start := time.Now()
	c, err := r.step(stepCtx, run, log)
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	result := "done"
	if err != nil {
		if errors.Is(stepCtx.Err(), context.DeadlineExceeded) && run.OpenOperation == nil {
			return r.commit(ctx, run, &model.Commit{State: model.StateTimedOut, ErrorCode: model.ErrorActiveTimeExceeded, LostCall: true})
		}
		result = "failed"
		log.Warn().Err(err).Int("failures", run.Failures+1).Msg("step failed")
		c = &model.Commit{State: run.State, Step: &model.Step{Kind: "error", Failed: true}, LostCall: true}
		if err = r.wait(ctx, run.Failures); err != nil {
			return err
		}
	}
	if c.Step != nil && c.Step.Failed && result == "done" {
		result = "failed"
		if err = r.wait(ctx, run.Failures); err != nil {
			return err
		}
	}
	kind := "none"
	if c.Step != nil {
		kind = c.Step.Kind
		c.Step.StartedAt = start.UTC()
	}
	span.SetName("step " + kind)
	err = r.commit(ctx, run, c)
	if errors.Is(err, repository.ErrConflict) {
		// Another run changed something that this action depends on. The next step checks again.
		result = "conflict"
		if err = r.wait(ctx, run.Failures); err != nil {
			return err
		}
		err = r.commit(ctx, run, &model.Commit{
			State: run.State, Step: &model.Step{Kind: kind, Failed: true, StartedAt: start.UTC()}, Calls: c.Calls, LostCall: c.LostCall,
		})
	}
	if err != nil {
		return err
	}
	r.metrics.StepDuration.WithLabelValues(kind, result).Observe(time.Since(start).Seconds())
	if result != "done" {
		span.SetStatus(codes.Error, result)
	}
	return nil
}

// step calls the agent. A panic or an unusable answer is a failed step and must not end the process.
func (r *Runner) step(ctx context.Context, run *model.Run, log *zerolog.Logger) (c *model.Commit, err error) {
	defer func() {
		if p := recover(); p != nil {
			log.Error().Str("panic", fmt.Sprint(p)).Bytes("stack", debug.Stack()).Msg("agent panicked")
			c, err = nil, errors.New("agent panicked")
		}
	}()
	c, err = r.agent.Step(ctx, run)
	switch {
	case err != nil:
		return nil, err
	case c == nil:
		return nil, errors.New("agent returned nothing")
	case len(c.Checkpoint) > model.MaxCheckpointBytes:
		return nil, fmt.Errorf("checkpoint has %d bytes; the limit is %d", len(c.Checkpoint), model.MaxCheckpointBytes)
	case c.State != run.State && !model.CanTransition(run.State, c.State):
		return nil, fmt.Errorf("%w: %s to %s", repository.ErrInvalidTransition, run.State, c.State)
	}
	return c, nil
}

// commit retries while the database is unreachable. If a commit was stored but its answer was lost, the
// version check rejects the retry and the run continues through recovery.
func (r *Runner) commit(ctx context.Context, run *model.Run, c *model.Commit) error {
	if err := r.fault(PointBeforeCommit); err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		err := r.runs.Commit(ctx, run, c, r.cfg.LeaseTTL)
		if err == nil {
			r.notify(run.ID)
			r.count(c)
			return r.fault(PointAfterCommit)
		}
		if errors.Is(err, repository.ErrLeaseLost) || errors.Is(err, repository.ErrInvalidTransition) ||
			errors.Is(err, repository.ErrOperationOpen) || errors.Is(err, repository.ErrConflict) || attempt+1 >= maxCommitAttempts {
			return err
		}
		if waitErr := r.wait(ctx, attempt); waitErr != nil {
			return errors.Join(err, waitErr)
		}
	}
}

func (r *Runner) wait(ctx context.Context, attempt int) error {
	timer := time.NewTimer(r.cfg.RetryDelay << min(attempt, 6))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}
