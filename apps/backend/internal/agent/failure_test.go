//go:build integration && failure

package agent_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/agent"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/fakes"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/llm"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/runner"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/service"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

var errCrash = errors.New("crash")

// setting reads a number that a developer can change, for example to repeat a failed seed.
func setting(t *testing.T, name string, value int) int {
	t.Helper()
	if s := os.Getenv(name); s != "" {
		n, err := strconv.Atoi(s)
		require.NoError(t, err)
		return n
	}
	return value
}

// with returns the harness for a subtest.
func (h *harness) with(t *testing.T) *harness {
	c := *h
	c.t = t
	return &c
}

func (h *harness) refunds(order string) []fakes.Effect {
	return slices.DeleteFunc(h.services.Effects("/refunds"), func(e fakes.Effect) bool { return e.Refund.OrderID != order })
}

func (h *harness) decideDirectly(e *model.Execution, approve bool) {
	h.t.Helper()
	row := h.db.Strings(h.t, "SELECT id::text FROM approvals WHERE execution_id = $1 UNION ALL SELECT encode(args_hash, 'hex') FROM approvals WHERE execution_id = $1", e.ID)
	require.Len(h.t, row, 2)
	hash, err := hex.DecodeString(row[1])
	require.NoError(h.t, err)
	_, err = h.approvals().Decide(h.t.Context(), &repository.Decision{
		TenantID: e.TenantID, UserID: "lead", Role: "support_lead", ApprovalID: uuid.MustParse(row[0]), Approve: approve, ArgsHash: hash, Reason: "checked",
	})
	require.NoError(h.t, err)
}

// Each case takes one run through one to three crashes at random points. Half of the cases also crash
// between the refund and its commit. The seed decides the order, the approval and the crash points.
func TestR1_SeededCrashes(t *testing.T) {
	cases, seed := setting(t, "FAILURE_CASES", 600), setting(t, "FAILURE_SEED", 1)
	const workers = 4
	faults := []struct {
		name  string
		fault fakes.Fault
	}{{"no fault", fakes.NoFault}, {"reply lost", fakes.LoseReply}, {"request lost", fakes.Lose}, {"request late", fakes.Delay}}

	var mu sync.Mutex
	crashes, ends, total, paid := map[string]int{}, map[string]int{}, 0, 0
	t.Run("cases", func(t *testing.T) {
		for group, f := range faults {
			seen := sync.Map{}
			shared := newRefundHarness(t, fakes.Options{Fault: func(_, key string) fakes.Fault {
				if _, again := seen.LoadOrStore(key, true); again {
					return fakes.NoFault
				}
				return f.fault
			}})
			for w := range workers {
				t.Run(fmt.Sprintf("%s/%d", f.name, w), func(t *testing.T) {
					t.Parallel()
					h := shared.with(t)
					for i := w; i < cases/len(faults); i += workers {
						rng := rand.New(rand.NewPCG(uint64(seed), uint64(i*len(faults)+group)))
						at, end, n := h.crashCase(rng, i)
						mu.Lock()
						for _, p := range at {
							crashes[p]++
						}
						ends[end]++
						total++
						paid += n
						mu.Unlock()
						if t.Failed() {
							t.Fatalf("case %d of %q failed; repeat it with FAILURE_SEED=%d", i, f.name, seed)
						}
					}
				})
			}
		}
	})
	if t.Failed() {
		return
	}
	assert.GreaterOrEqual(t, total, min(cases, 500))
	t.Logf("seed %d: %d cases, %d refunds paid, 0 duplicate, 0 lost", seed, total, paid)
	t.Logf("ends: %v", ends)
	points := make([]string, 0, len(crashes))
	for p := range crashes {
		points = append(points, p)
	}
	slices.Sort(points)
	for _, p := range points {
		t.Logf("%4d crashes: %s", crashes[p], p)
	}
	if cases >= 500 {
		assert.Greater(t, crashes[refundWindow], 100, "the most dangerous moment must be covered well")
		for _, p := range []string{"claimed, RUNNING", "before_commit, RUNNING", "after_commit, RUNNING", "before_commit, WAITING_FOR_TOOL", "after_commit, WAITING_FOR_TOOL"} {
			assert.Positive(t, crashes[p], p)
		}
	}
}

const refundWindow = "after the refund, before its commit"

// crashCase returns where the run crashed, how it ended and how many refunds were paid.
func (h *harness) crashCase(rng *rand.Rand, i int) (at []string, end string, paid int) {
	t := h.t
	late, approve := []int{40, 90, 90}[rng.IntN(3)], rng.IntN(5) > 0
	order := fmt.Sprintf("ord_late%d_alice_%d", late, i)
	e := apptest.Submit(t, h.db, forOrder(order))
	hits, next, left, aim := 0, 1+rng.IntN(45), 1+rng.IntN(3), rng.IntN(2) == 0
	fault := func(c *runner.Config) {
		c.Fault = func(p runner.Point) error {
			hits++
			var where string
			if aim && p == runner.PointBeforeCommit && len(h.refunds(order)) == 1 && h.calls("state", e)[0] == "DISPATCHED" {
				aim, where = false, refundWindow
			} else if left > 0 && hits >= next {
				left, next = left-1, hits+1+rng.IntN(20)
				where = string(p) + ", " + string(apptest.Reload(t, h.db, e).State)
			}
			if where == "" {
				return nil
			}
			at = append(at, where)
			return errCrash
		}
	}
	got := e
	for n := 0; n < 10 && !got.State.Terminal(); n++ {
		got = h.run(llm.Fake{}, e, fault)
		switch {
		case got.State == model.StateWaitingForApproval:
			h.decideDirectly(e, approve)
		case got.State.Held():
			h.takeover(e)
		}
	}
	require.Equal(t, model.StateCompleted, got.State, "crashes at %v: %s", at, got.ErrorCode)
	want, end := 1, "refunded without approval"
	if late == 90 {
		end = "refunded after approval"
		if !approve {
			want, end = 0, "rejected, not refunded"
		}
	}
	refunds := h.refunds(order)
	require.Len(t, refunds, want, "crashes at %v", at)
	if want == 1 {
		require.EqualValues(t, map[int]int{40: 35_000, 90: 70_000}[late], refunds[0].Refund.AmountPaise)
		require.Equal(t, []string{"SUCCEEDED", "SUCCEEDED"}, h.calls("state", e), "the refund and the message are recorded")
	}
	h.db.Events(t, e.ID)
	return at, end, len(refunds)
}

// chaosQueue is a queue that delivers every message at least twice, in random order, and repeats old ones.
type chaosQueue struct {
	mu         sync.Mutex
	rng        *rand.Rand
	fresh, all []model.OutboxMessage
	deliveries int
}

func (q *chaosQueue) Publish(_ context.Context, m model.OutboxMessage) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.fresh, q.all = append(q.fresh, m), append(q.all, m)
	return nil
}

func (q *chaosQueue) take() []model.OutboxMessage {
	q.mu.Lock()
	defer q.mu.Unlock()
	batch := slices.Concat(q.fresh, q.fresh)
	for range len(q.fresh) {
		batch = append(batch, q.all[q.rng.IntN(len(q.all))])
	}
	q.fresh = nil
	q.rng.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
	q.deliveries += len(batch)
	return batch
}

func (q *chaosQueue) deliver(ctx context.Context, batch []model.OutboxMessage, handle runner.Handler) error {
	var wg sync.WaitGroup
	errs := make([]error, len(batch))
	for i, m := range batch {
		var p model.DispatchPayload
		if err := json.Unmarshal(m.Payload, &p); err != nil {
			return err
		}
		wg.Go(func() { errs[i] = handle(ctx, p.TenantID, p.ExecutionID) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

func TestR1_EveryMessageTwiceAndOutOfOrder(t *testing.T) {
	const runs = 60
	h := newRefundHarness(t, fakes.Options{})
	log, metrics := zerolog.Nop(), telemetry.NewMetrics()
	q := &chaosQueue{rng: rand.New(rand.NewPCG(uint64(setting(t, "FAILURE_SEED", 1)), 0))}
	scheduler := service.NewScheduler(h.db.Config.Scheduler, repository.NewOutboxRepository(h.db.System), nil, h.recovery(), nil, q, h.registry(), clock.System{}, metrics, &log)
	a, err := agent.New(agent.Deps{
		Provider: llm.Fake{}, Registry: h.registry(), Actions: repository.NewActionRepository(h.db.App), Clock: clock.System{}, IDs: idgen.V7{}, ApprovalTTL: time.Hour,
	})
	require.NoError(t, err)
	repo := repository.NewRunRepository(h.db.App, clock.System{}, idgen.V7{}).ReservingFor(a.CallBudget())
	worker := func() *runner.Runner {
		return runner.New(runner.Config{Owner: uuid.NewString(), LeaseTTL: time.Minute, RenewEvery: 5 * time.Second, RetryDelay: time.Millisecond}, repo, a, metrics, &log)
	}
	workers := []*runner.Runner{worker(), worker()}
	either := func(ctx context.Context, tenant string, id uuid.UUID) error {
		q.mu.Lock()
		w := workers[q.rng.IntN(len(workers))]
		q.mu.Unlock()
		return w.Handle(ctx, tenant, id)
	}

	list := make([]*model.Execution, runs)
	for i := range list {
		list[i] = apptest.Submit(t, h.db, forOrder(fmt.Sprintf("ord_late%d_alice_%d", []int{40, 90}[i%2], i)))
	}
	deadline := time.Now().Add(2 * time.Minute)
	for open := runs; open > 0; {
		require.True(t, time.Now().Before(deadline), "%d runs did not end", open)
		_, err = scheduler.RelayOnce(t.Context())
		require.NoError(t, err)
		require.NoError(t, q.deliver(t.Context(), q.take(), either))
		open = 0
		for _, e := range list {
			got := apptest.Reload(t, h.db, e)
			if got.State == model.StateWaitingForApproval {
				h.decideDirectly(e, true)
			}
			if !got.State.Terminal() {
				open++
			}
		}
	}
	versions := func() []string { return h.db.Strings(t, "SELECT state || version FROM executions ORDER BY id") }
	before := versions()
	slices.Reverse(q.all)
	require.NoError(t, q.deliver(t.Context(), q.all, either), "messages for runs that have ended")
	assert.Equal(t, before, versions(), "late messages change nothing")

	for i, e := range list {
		assert.Equal(t, model.StateCompleted, apptest.Reload(t, h.db, e).State)
		assert.Len(t, h.refunds(fmt.Sprintf("ord_late%d_alice_%d", []int{40, 90}[i%2], i)), 1)
		h.db.Events(t, e.ID)
		assert.Equal(t, []string{strconv.Itoa(1 + i%2)}, h.db.Strings(t, "SELECT lease_token::text FROM executions WHERE id = $1", e.ID),
			"claimed once for each time it was queued")
	}
	t.Logf("%d runs, %d messages, %d deliveries, %d refunds", runs, len(q.all), q.deliveries+len(q.all), len(h.services.Effects("/refunds")))
}

// The worker stops right after the refund was paid. It wakes up when another worker has finished the run.
func TestR3_WorkerPausedAfterTheRefundCannotCommit(t *testing.T) {
	h := newRefundHarness(t, fakes.Options{})
	e := apptest.Submit(t, h.db, forOrder("ord_40"))
	paused, wake, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		stopped := false
		h.run(llm.Fake{}, e, func(c *runner.Config) {
			c.Fault = func(p runner.Point) error {
				if !stopped && p == runner.PointBeforeCommit && len(h.refunds("ord_40")) == 1 {
					stopped = true
					close(paused)
					<-wake
				}
				return nil
			}
		})
	}()
	select {
	case <-paused:
	case <-time.After(time.Minute):
		t.Fatal("the refund was never paid")
	}
	h.takeover(e)
	finished := h.run(llm.Fake{}, e)
	require.Equal(t, model.StateCompleted, finished.State)
	events := h.db.Events(t, e.ID)
	close(wake)
	<-done
	after := apptest.Reload(t, h.db, e)
	assert.Equal(t, finished.Version, after.Version, "the late commit was rejected")
	assert.Equal(t, events, h.db.Events(t, e.ID))
	assert.Len(t, h.refunds("ord_40"), 1)
	assert.Equal(t, []string{"SUCCEEDED", "SUCCEEDED"}, h.calls("state", e))
}
