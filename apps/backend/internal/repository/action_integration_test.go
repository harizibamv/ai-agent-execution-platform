//go:build integration

package repository_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

// The agent checks an approval before it dispatches. This is the second check, in the commit itself.
func TestR5_CommitUsesAnApprovalOnlyIfItStillFits(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	approvals := repository.NewApprovalRepository(db.App, clock.System{}, idgen.V7{})
	changeCall := func(a *model.Action) {
		a.Call.Args = []byte(`{"order_id":"ord_1","reason":"late_delivery","amount_paise":70001}`)
		a.Call.ArgsHash, a.Call.AmountPaise = model.HashArgs(a.Call.Tool, a.Call.Args), 70_001
	}
	cases := map[string]struct {
		tamper string // changes the stored approval $1
		change func(*model.Action)
		ok     bool
	}{
		"valid":                           {ok: true},
		"other arguments":                 {tamper: `UPDATE approvals SET args_hash = sha256('other') WHERE id = $1`},
		"expired":                         {tamper: `UPDATE approvals SET expires_at = now() - interval '1 second' WHERE id = $1`},
		"already used":                    {tamper: `UPDATE approvals SET state = 'CONSUMED' WHERE id = $1`},
		"unknown approval":                {change: func(a *model.Action) { a.ApprovalID = new(uuid.UUID) }},
		"changed call":                    {change: changeCall},
		"changed call, approval left out": {change: func(a *model.Action) { changeCall(a); a.ApprovalID = nil }},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e := apptest.Submit(t, db)
			ask := apptest.AskApproval(t, db, e)
			_, err := approvals.Decide(t.Context(), &repository.Decision{
				TenantID: e.TenantID, UserID: "lead", Role: "support_lead", ApprovalID: ask.ID, Approve: true, ArgsHash: ask.ArgsHash, Reason: "checked",
			})
			require.NoError(t, err)
			known, err := repository.NewActionRepository(db.App).Load(t.Context(), e.TenantID, ask.ToolCallID, "ord_1")
			require.NoError(t, err)
			if tc.tamper != "" {
				db.Exec(t, tc.tamper, ask.ID)
			}
			action := &model.Action{Call: *known.Call, Expected: known.Refunded, ApprovalID: &ask.ID}
			action.Call.State = model.CallDispatched
			if tc.change != nil {
				tc.change(action)
			}
			c := step(`{}`)
			c.State, c.Action = model.StateWaitingForTool, action
			err = runs(db).Commit(t.Context(), claim(t, db, e, "worker"), c, ttl)
			state := db.Strings(t, "SELECT state FROM tool_calls WHERE execution_id = $1", e.ID)
			if tc.ok {
				require.NoError(t, err)
				assert.Equal(t, []string{"DISPATCHED"}, state)
				assert.Equal(t, []string{"CONSUMED"}, db.Strings(t, "SELECT state FROM approvals WHERE id = $1", ask.ID))
				return
			}
			require.ErrorIs(t, err, repository.ErrConflict)
			assert.Equal(t, []string{"PROPOSED"}, state, "nothing was dispatched")
		})
	}
}
