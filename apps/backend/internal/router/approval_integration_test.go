//go:build integration

package router

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

var (
	lead      = auth.Identity{TenantID: apptest.TenantA, UserID: "lead", Role: auth.RoleSupportLead}
	otherLead = auth.Identity{TenantID: apptest.TenantB, UserID: "lead", Role: auth.RoleSupportLead}
)

func decision(verdict, hash string) string {
	return fmt.Sprintf(`{"decision":%q,"args_hash":%q,"reason":"checked"}`, verdict, hash)
}

func TestR5_DecisionsAreChecked(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	approval := apptest.AskApproval(t, a.db, apptest.Submit(t, a.db))
	path := "/api/v1/approvals/" + approval.ID.String()
	shown := a.call(lead, http.MethodGet, path, "", "")
	require.Equal(t, http.StatusOK, shown.status, shown.raw)
	hash := shown.body["args_hash"].(string)
	assert.EqualValues(t, 70_000, shown.body["args"].(map[string]any)["amount_paise"])

	self := lead
	self.UserID = "alice" // the requester was promoted
	refused := []struct {
		name   string
		who    auth.Identity
		body   string
		status int
		code   string
	}{
		{"customer", alice, decision("approve", hash), 403, "FORBIDDEN"},
		{"support agent", agentA, decision("approve", hash), 403, "FORBIDDEN"},
		{"requester", self, decision("approve", hash), 403, "SELF_APPROVAL_FORBIDDEN"},
		{"R7: other tenant", otherLead, decision("approve", hash), 404, "NOT_FOUND"},
		{"changed arguments", lead, decision("approve", strings.Repeat("0", 64)), 409, "APPROVAL_ARGS_MISMATCH"},
		{"no hash", lead, `{"decision":"approve"}`, 400, "BAD_REQUEST"},
		{"unknown decision", lead, decision("maybe", hash), 400, "BAD_REQUEST"},
	}
	for _, tc := range refused {
		r := a.call(tc.who, http.MethodPost, path+"/decision", "", tc.body)
		assert.Equal(t, tc.status, r.status, tc.name)
		assert.Equal(t, tc.code, r.body["code"], tc.name)
	}
	assert.Equal(t, "REQUESTED", a.call(lead, http.MethodGet, path, "", "").body["state"])
	assert.Equal(t, "WAITING_FOR_APPROVAL", a.state(approval.ExecutionID.String()))

	ok := a.call(lead, http.MethodPost, path+"/decision", "", decision("approve", hash))
	require.Equal(t, http.StatusOK, ok.status, ok.raw)
	assert.Equal(t, "APPROVED", ok.body["state"])
	assert.Equal(t, "QUEUED", a.state(approval.ExecutionID.String()))
	again := a.call(lead, http.MethodPost, path+"/decision", "", decision("reject", hash))
	assert.Equal(t, http.StatusConflict, again.status)
	assert.Equal(t, "APPROVAL_ALREADY_DECIDED", again.body["code"])
	events := a.db.Events(t, approval.ExecutionID)
	assert.Equal(t, []string{"approval.decided", "execution.queued"}, events[len(events)-2:])
}

func TestR5_ConcurrentDecisionsCountOnce(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	approval := apptest.AskApproval(t, a.db, apptest.Submit(t, a.db))
	a.db.Exec(t, "DELETE FROM outbox")
	hash := fmt.Sprintf("%x", approval.ArgsHash)
	var mu sync.Mutex
	statuses := map[int]int{}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			who := lead
			who.UserID = fmt.Sprint("lead", i)
			r := a.call(who, http.MethodPost, "/api/v1/approvals/"+approval.ID.String()+"/decision", "", decision([]string{"approve", "reject"}[i%2], hash))
			mu.Lock()
			defer mu.Unlock()
			statuses[r.status]++
		})
	}
	wg.Wait()
	assert.Equal(t, map[int]int{http.StatusOK: 1, http.StatusConflict: 19}, statuses)
	assert.Equal(t, 1, a.count("outbox"))
}

func TestR5_ExpiredApprovalCannotBeDecided(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	approval := apptest.AskApproval(t, a.db, apptest.Submit(t, a.db))
	a.clock.Advance(25 * time.Hour)
	r := a.call(lead, http.MethodPost, "/api/v1/approvals/"+approval.ID.String()+"/decision", "", decision("approve", fmt.Sprintf("%x", approval.ArgsHash)))
	assert.Equal(t, http.StatusConflict, r.status)
	assert.Equal(t, "APPROVAL_EXPIRED", r.body["code"])
}

func TestR5_DatabaseRejectsApprovalShortcuts(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	id := apptest.AskApproval(t, a.db, apptest.Submit(t, a.db)).ID
	try := func(set string) error {
		_, err := a.db.Owner.Pool.Exec(t.Context(), "UPDATE approvals SET "+set+" WHERE id = $1", id)
		return err
	}
	require.Error(t, try("state = 'CONSUMED'"), "it was never approved")
	require.Error(t, try("decided_by = requested_by"))
	require.NoError(t, try("state = 'APPROVED'"))
	require.NoError(t, try("state = 'CONSUMED'"))
	for _, s := range []model.ApprovalState{model.ApprovalApproved, model.ApprovalRequested, model.ApprovalRejected} {
		require.Error(t, try("state = '"+string(s)+"'"), "a used approval stays used")
	}
}

func TestApprovalsAreListedForLeadsOnly(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	var want []string
	for range 3 {
		want = append([]string{apptest.AskApproval(t, a.db, apptest.Submit(t, a.db)).ID.String()}, want...)
	}
	first := a.call(lead, http.MethodGet, "/api/v1/approvals?state=REQUESTED&limit=2", "", "")
	require.Equal(t, http.StatusOK, first.status, first.raw)
	second := a.call(lead, http.MethodGet, "/api/v1/approvals?limit=2&cursor="+first.body["next_cursor"].(string), "", "")
	var got []string
	for _, page := range []reply{first, second} {
		for _, item := range page.body["data"].([]any) {
			got = append(got, item.(map[string]any)["approval_id"].(string))
		}
	}
	assert.Equal(t, want, got)
	assert.Empty(t, a.call(otherLead, http.MethodGet, "/api/v1/approvals", "", "").body["data"], "R7")
	assert.Equal(t, http.StatusNotFound, a.call(otherLead, http.MethodGet, "/api/v1/approvals/"+want[0], "", "").status, "R7")
	assert.Equal(t, http.StatusNotFound, a.call(lead, http.MethodGet, "/api/v1/approvals/"+uuid.NewString(), "", "").status)
	for _, who := range []auth.Identity{alice, agentA} {
		assert.Equal(t, http.StatusForbidden, a.call(who, http.MethodGet, "/api/v1/approvals", "", "").status)
		assert.Equal(t, http.StatusForbidden, a.call(who, http.MethodGet, "/api/v1/approvals/"+want[0], "", "").status)
	}
}
