//go:build integration

package repository_test

import (
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

const ttl = time.Minute

func runs(db *apptest.DB) *repository.RunRepository {
	return repository.NewRunRepository(db.App, clock.System{}, idgen.V7{})
}

func recovery(db *apptest.DB) *repository.RecoveryRepository {
	return repository.NewRecoveryRepository(db.System, clock.System{}, idgen.V7{})
}

func claim(t *testing.T, db *apptest.DB, e *model.Execution, owner string) *model.Run {
	t.Helper()
	run, err := runs(db).Claim(t.Context(), e.TenantID, e.ID, owner, ttl)
	require.NoError(t, err)
	return run
}

func step(checkpoint string) *model.Commit {
	return &model.Commit{State: model.StateRunning, Step: &model.Step{Kind: "test"}, Checkpoint: json.RawMessage(checkpoint)}
}

func TestR2_DatabaseAllowsTheSameTransitionsAsGo(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	e := apptest.Submit(t, db)
	ctx := t.Context()
	for _, from := range model.States {
		for _, to := range model.States {
			if from == to {
				continue
			}
			tx, err := db.Owner.Pool.Begin(ctx)
			require.NoError(t, err)
			// This setting switches triggers off, only to reach the starting state.
			_, err = tx.Exec(ctx, "SET LOCAL session_replication_role = replica")
			require.NoError(t, err)
			_, err = tx.Exec(ctx, "UPDATE executions SET state = $2 WHERE id = $1", e.ID, from)
			require.NoError(t, err)
			_, err = tx.Exec(ctx, "SET LOCAL session_replication_role = origin")
			require.NoError(t, err)
			_, err = tx.Exec(ctx, "UPDATE executions SET state = $2 WHERE id = $1", e.ID, to)
			assert.Equal(t, model.CanTransition(from, to), err == nil, "%s to %s: %v", from, to, err)
			require.NoError(t, tx.Rollback(ctx))
		}
	}
}

func TestR2_CommitRejectsAnIllegalTransition(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	e := apptest.Submit(t, db)
	run := claim(t, db, e, "w1")
	for _, state := range []model.State{model.StateCreated, "NONSENSE"} {
		require.ErrorIs(t, runs(db).Commit(t.Context(), run, &model.Commit{State: state}, ttl), repository.ErrInvalidTransition)
	}
	assert.Equal(t, model.StateRunning, apptest.Reload(t, db, e).State)
}

func TestClaimIsExclusive(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	e := apptest.Submit(t, db)
	var won atomic.Int32
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			_, err := runs(db).Claim(t.Context(), e.TenantID, e.ID, uuid.NewString(), ttl)
			if err == nil {
				won.Add(1)
				return
			}
			assert.ErrorIs(t, err, repository.ErrNotClaimable)
		})
	}
	wg.Wait()
	assert.EqualValues(t, 1, won.Load())
}

func TestR7_ForgedMessageCannotClaimAnotherTenantsRun(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	e := apptest.Submit(t, db)
	_, err := runs(db).Claim(t.Context(), apptest.TenantB, e.ID, "w1", ttl)
	require.ErrorIs(t, err, repository.ErrNotClaimable)
}

func TestCommitStoresStepCheckpointAndEventTogether(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	e := apptest.Submit(t, db)
	run := claim(t, db, e, "w1")
	c := step(`{"n":1}`)
	c.Events = []model.NewEvent{{Type: "plan.created", Data: map[string]int{"steps": 2}}}
	require.NoError(t, runs(db).Commit(t.Context(), run, c, ttl))
	assert.Equal(t, 1, run.Steps)
	require.NoError(t, runs(db).Commit(t.Context(), run, &model.Commit{State: model.StateCompleted, Result: json.RawMessage(`{"ok":true}`)}, ttl))

	assert.Equal(t, []string{"execution.queued", "execution.started", "plan.created", "step.completed", "execution.completed"}, db.Events(t, e.ID))
	assert.JSONEq(t, `{"n":1}`, db.Strings(t, "SELECT data::text FROM checkpoints WHERE execution_id = $1", e.ID)[0])
	got := apptest.Reload(t, db, e)
	assert.Equal(t, model.StateCompleted, got.State)
	assert.JSONEq(t, `{"ok":true}`, string(got.Result))
	assert.NotNil(t, got.FinishedAt)
	assert.Equal(t, []string{"0"}, db.Strings(t, "SELECT count(lease_expires_at)::text FROM executions WHERE id = $1", e.ID), "the lease is gone")
}

func TestR3_ExpiredLeaseCannotWrite(t *testing.T) {
	t.Parallel()
	every := map[string]*model.Commit{
		"next step": step(`{"n":2}`),
		"complete":  {State: model.StateCompleted},
		"fail":      {State: model.StateFailed, ErrorCode: "X"},
		"tool":      {State: model.StateWaitingForTool},
		"approval":  {State: model.StateWaitingForApproval},
		"release":   {State: model.StateQueued},
	}
	for _, takenOver := range []bool{false, true} {
		for name, c := range every {
			t.Run(name+map[bool]string{false: " before takeover", true: " after takeover"}[takenOver], func(t *testing.T) {
				t.Parallel()
				db := apptest.NewDB(t)
				e := apptest.Submit(t, db)
				old := claim(t, db, e, "w1")
				require.NoError(t, runs(db).Commit(t.Context(), old, step(`{"n":1}`), ttl))
				db.ExpireLease(t, e.ID)
				if takenOver {
					recovered, err := recovery(db).RecoverExpired(t.Context(), 10)
					require.NoError(t, err)
					require.Len(t, recovered, 1)
					claim(t, db, e, "w2")
				}
				before := apptest.Reload(t, db, e)

				require.ErrorIs(t, runs(db).Commit(t.Context(), old, c, ttl), repository.ErrLeaseLost)
				held, err := runs(db).Renew(t.Context(), "w1", []model.Lease{old.Lease()}, ttl)
				require.NoError(t, err)
				assert.Empty(t, held, "an expired lease is never revived")

				assert.Equal(t, before, apptest.Reload(t, db, e))
				assert.Equal(t, []string{"1"}, db.Strings(t, "SELECT count(*)::text FROM checkpoints WHERE execution_id = $1", e.ID))
				assert.Equal(t, []string{"1"}, db.Strings(t, "SELECT count(*)::text FROM execution_steps WHERE execution_id = $1", e.ID))
			})
		}
	}
}

func TestRenewExtendsOnlyLeasesThatAreHeld(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	mine, other := apptest.Submit(t, db), apptest.Submit(t, db, func(e *model.Execution) { e.TenantID = apptest.TenantB })
	a, b := claim(t, db, mine, "w1"), claim(t, db, other, "w1")
	db.Exec(t, "UPDATE executions SET lease_expires_at = clock_timestamp() + interval '20 seconds'")
	held, err := runs(db).Renew(t.Context(), "w1", []model.Lease{a.Lease(), b.Lease()}, time.Hour)
	require.NoError(t, err)
	assert.ElementsMatch(t, []uuid.UUID{mine.ID, other.ID}, held, "one statement covers all tenants")
	assert.Equal(t, []string{"2"}, db.Strings(t, "SELECT count(*)::text FROM executions WHERE lease_expires_at > clock_timestamp() + interval '50 minutes'"))
	held, err = runs(db).Renew(t.Context(), "someone-else", []model.Lease{a.Lease()}, time.Hour)
	require.NoError(t, err)
	assert.Empty(t, held)
}

func TestRecoveryStopsAfterRepeatedCrashesWithoutProgress(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	e := apptest.Submit(t, db)
	crash := func() {
		db.ExpireLease(t, e.ID)
		_, err := recovery(db).RecoverExpired(t.Context(), 10)
		require.NoError(t, err)
	}
	for range repository.MaxRecoveries {
		claim(t, db, e, "w")
		crash()
	}
	require.Equal(t, model.StateQueued, apptest.Reload(t, db, e).State)

	run := claim(t, db, e, "w")
	require.NoError(t, runs(db).Commit(t.Context(), run, step("{}"), ttl)) // progress starts the count again
	crash()
	for range repository.MaxRecoveries {
		require.Equal(t, model.StateQueued, apptest.Reload(t, db, e).State)
		claim(t, db, e, "w")
		crash()
	}
	got := apptest.Reload(t, db, e)
	assert.Equal(t, model.StateFailed, got.State)
	assert.Equal(t, "RECOVERY_EXHAUSTED", got.ErrorCode)
}

func TestRecoveryIgnoresLiveLeases(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	claim(t, db, apptest.Submit(t, db), "w1")
	recovered, err := recovery(db).RecoverExpired(t.Context(), 10)
	require.NoError(t, err)
	assert.Empty(t, recovered)
}

func TestLostDispatchIsSentAgainWithBackoff(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	e := apptest.Submit(t, db)
	db.Exec(t, "DELETE FROM outbox") // published, and then lost with Redis
	now := time.Now()
	at := func(d time.Duration) int {
		r := repository.NewRecoveryRepository(db.System, clock.NewFake(now.Add(d)), idgen.V7{})
		n, err := r.Redispatch(t.Context(), 10)
		require.NoError(t, err)
		db.Exec(t, "DELETE FROM outbox")
		return n
	}
	assert.Equal(t, 0, at(9*time.Second))
	assert.Equal(t, 1, at(11*time.Second))
	assert.Equal(t, 0, at(20*time.Second), "the second wait is longer")
	assert.Equal(t, 1, at(32*time.Second))

	db.Exec(t, "INSERT INTO outbox VALUES ($1, 'tenant-a', 'x', '{}', $2)", uuid.New(), now)
	n, err := repository.NewRecoveryRepository(db.System, clock.NewFake(now.Add(time.Hour)), idgen.V7{}).Redispatch(t.Context(), 10)
	require.NoError(t, err)
	assert.Equal(t, 0, n, "while the relay is behind, more messages would only add to the pile")
	claim(t, db, e, "w1")
}

func TestStopParkedEndsOldAndCancelledRuns(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	now := time.Now()
	old := apptest.Submit(t, db, func(e *model.Execution) { e.CreatedAt = now.Add(-49 * time.Hour) })
	fresh := apptest.Submit(t, db)
	oldButActive := apptest.Submit(t, db, func(e *model.Execution) { e.CreatedAt = now.Add(-49 * time.Hour) })
	claim(t, db, oldButActive, "w1")
	// The cancel request arrived just before the worker asked for approval.
	cancelled := apptest.Submit(t, db)
	run := claim(t, db, cancelled, "w1")
	db.Exec(t, "UPDATE executions SET cancel_requested = true WHERE id = $1", cancelled.ID)
	require.NoError(t, runs(db).Commit(t.Context(), run, &model.Commit{State: model.StateWaitingForApproval}, ttl))

	n, err := recovery(db).StopParked(t.Context(), now.Add(-48*time.Hour), 10)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Equal(t, model.StateTimedOut, apptest.Reload(t, db, old).State)
	assert.Equal(t, model.StateCancelled, apptest.Reload(t, db, cancelled).State)
	assert.Equal(t, model.StateQueued, apptest.Reload(t, db, fresh).State)
	assert.Equal(t, model.StateRunning, apptest.Reload(t, db, oldButActive).State)
}

func TestActiveTimeIsCountedAcrossClaims(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	e := apptest.Submit(t, db)
	run := claim(t, db, e, "w1")
	db.Exec(t, "UPDATE executions SET active_since = clock_timestamp() - interval '7 seconds'")
	require.NoError(t, runs(db).Commit(t.Context(), run, &model.Commit{State: model.StateQueued}, ttl))
	db.Exec(t, "UPDATE executions SET updated_at = now() - interval '1 hour'") // waiting is free
	again := claim(t, db, e, "w2")
	assert.InDelta(t, 7, again.ActiveTime.Seconds(), 1)
}

func TestSystemRoleCannotReadCustomerMessages(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	_, err := db.System.Pool.Exec(t.Context(), "SELECT input FROM executions")
	require.ErrorContains(t, err, "permission denied")
	require.NoError(t, db.App.WithTenant(t.Context(), apptest.TenantA, func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "SELECT input FROM executions")
		return err
	}))
}
