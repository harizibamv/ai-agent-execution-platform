//go:build integration

package testing

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
)

// Submit stores a queued run. change may adjust it first.
func Submit(t *testing.T, db *DB, change ...func(*model.Execution)) *model.Execution {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Microsecond)
	e := model.Execution{
		ID: uuid.Must(uuid.NewV7()), TenantID: TenantA, UserID: "alice", UserRole: "customer", Agent: "support-resolution",
		State: model.StateQueued, Version: 1, Input: model.Input{OrderID: "ord_1", Message: "late"},
		Limits: model.DefaultLimits(), CreatedAt: now, UpdatedAt: now,
	}
	for _, c := range change {
		c(&e)
	}
	run, _, err := repository.NewExecutionRepository(db.App).Submit(t.Context(), &repository.SubmitParams{
		Execution: e, IdempotencyKey: e.ID.String(), RequestHash: []byte{1}, KeyExpiresAt: now.Add(time.Hour), OutboxID: uuid.New(),
	})
	require.NoError(t, err)
	return run
}

// Reload reads a run as it is stored now.
func Reload(t *testing.T, db *DB, e *model.Execution) *model.Execution {
	t.Helper()
	got, err := repository.NewExecutionRepository(db.App).Get(t.Context(), e.TenantID, "", e.ID)
	require.NoError(t, err)
	return got
}

// Exec runs a statement as the owner, without row-level security.
func (db *DB) Exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := db.Owner.Pool.Exec(t.Context(), sql, args...)
	require.NoError(t, err)
}

// ExpireLease makes the run's lease look long expired, as if its worker had been silent. "Now" would not be
// enough: the clock of a Docker VM was measured to step back by up to 1.7 s, which makes the lease valid again.
func (db *DB) ExpireLease(t *testing.T, id uuid.UUID) {
	t.Helper()
	db.Exec(t, "UPDATE executions SET lease_expires_at = clock_timestamp() - interval '1 minute' WHERE id = $1", id)
}

// Strings returns the first column of a query as text.
func (db *DB) Strings(t *testing.T, sql string, args ...any) []string {
	t.Helper()
	rows, err := db.Owner.Pool.Query(t.Context(), sql, args...)
	require.NoError(t, err)
	defer rows.Close()
	list := []string{}
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		list = append(list, s)
	}
	require.NoError(t, rows.Err())
	return list
}

// Events returns the run's event types in order, and checks that their numbers have no gap.
func (db *DB) Events(t *testing.T, id uuid.UUID) []string {
	t.Helper()
	var gaps int
	require.NoError(t, db.Owner.Pool.QueryRow(t.Context(), `
		SELECT count(*) FROM (SELECT seq, row_number() OVER (ORDER BY seq) AS n FROM execution_events WHERE execution_id = $1) e
		WHERE seq <> n`, id).Scan(&gaps))
	require.Zero(t, gaps, "event numbers have gaps or duplicates")
	return db.Strings(t, "SELECT type FROM execution_events WHERE execution_id = $1 ORDER BY seq", id)
}

// AskApproval brings a queued run to the point where a refund of Rs 700 waits for a support lead.
func AskApproval(t *testing.T, db *DB, e *model.Execution) *model.Approval {
	t.Helper()
	runs := repository.NewRunRepository(db.App, clock.System{}, idgen.V7{})
	run, err := runs.Claim(t.Context(), e.TenantID, e.ID, "worker", time.Minute)
	require.NoError(t, err)
	args := []byte(`{"order_id":"ord_1","reason":"late_delivery","amount_paise":70000}`)
	call := model.ToolCall{
		ID: uuid.Must(uuid.NewV7()), Tool: model.ToolIssueRefund, Args: args, ArgsHash: model.HashArgs(model.ToolIssueRefund, args),
		State: model.CallProposed, OrderID: "ord_1", Reason: model.ReasonLateDelivery, AmountPaise: 70_000,
	}
	ask := &model.Approval{ID: uuid.Must(uuid.NewV7()), Evidence: []byte(`{}`), RequiredRole: "support_lead", ExpiresAt: time.Now().Add(24 * time.Hour)}
	require.NoError(t, runs.Commit(t.Context(), run, &model.Commit{State: model.StateWaitingForApproval, Action: &model.Action{Call: call, Ask: ask}}, time.Minute))
	ask.ExecutionID, ask.ToolCallID, ask.ArgsHash = e.ID, call.ID, call.ArgsHash
	return ask
}
