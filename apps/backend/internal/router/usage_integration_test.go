//go:build integration

package router

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

const addCall = `INSERT INTO llm_calls SELECT gen_random_uuid(), tenant_id, id, 1, 'fake', 'act', 100, 0, 0, 10, $1, 5, $2 FROM executions WHERE tenant_id = 'tenant-a' LIMIT 1`

func TestQuotasRefuseNewRunsOnly(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	refresh := func() {
		t.Helper()
		require.NoError(t, repository.NewUsageRepository(a.db.System, a.clock).Refresh(t.Context()))
	}
	refused := func(key, message string) {
		t.Helper()
		r := a.submit(alice, key, "late")
		assert.Equal(t, http.StatusTooManyRequests, r.status, r.raw)
		assert.Equal(t, "QUOTA_EXCEEDED", r.body["code"])
		assert.Contains(t, r.body["message"], message)
	}
	a.db.Exec(t, `UPDATE tenants SET max_active_runs = 2, max_daily_cost_nano_usd = 1000 WHERE id = $1`, apptest.TenantA)
	first := a.submit(alice, "k1", "late")
	require.Equal(t, http.StatusAccepted, first.status)
	require.Equal(t, http.StatusAccepted, a.submit(amir, "k2", "late").status)
	refresh()
	runs := a.count("executions")
	refused("k3", "active runs")
	assert.Equal(t, runs, a.count("executions"), "a refused run leaves nothing behind")
	assert.Equal(t, 2, a.count("idempotency_keys"))
	again := a.submit(alice, "k1", "late")
	assert.Equal(t, http.StatusAccepted, again.status, "a repeat of an accepted request is still answered")
	assert.Equal(t, first.body["execution_id"], again.body["execution_id"])
	assert.Equal(t, http.StatusAccepted, a.submit(bob, "k1", "late").status, "other tenants are not affected")

	a.db.Exec(t, `UPDATE executions SET state = 'CANCELLED', finished_at = now() WHERE tenant_id = $1`, apptest.TenantA)
	refresh()
	require.Equal(t, http.StatusAccepted, a.submit(alice, "k3", "late").status, "the same key works once there is room")

	a.db.Exec(t, addCall, 1000, a.clock.Now())
	refresh()
	refused("k4", "budget")
	a.clock.Advance(24 * time.Hour)
	assert.Equal(t, http.StatusAccepted, a.submit(alice, "k4", "late").status, "a new day has a new budget, even before it is counted")
}

func TestUsageIsCountedOncePerCall(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	usage := repository.NewUsageRepository(a.db.System, a.clock)
	noon := time.Now().UTC().Truncate(24 * time.Hour).Add(12 * time.Hour)
	a.clock.Advance(noon.Sub(a.clock.Now()))
	apptest.Submit(t, a.db)
	for _, at := range []time.Duration{-13 * time.Hour, -2 * time.Hour, 0} { // the first one was yesterday
		a.db.Exec(t, addCall, 500, noon.Add(at))
	}
	for range 3 {
		require.NoError(t, usage.Refresh(t.Context()))
	}
	a.db.Exec(t, addCall, 500, noon.Add(-time.Minute)) // arrives late, in an hour that was already counted
	require.NoError(t, usage.Refresh(t.Context()))

	op := operator
	op.TenantID = apptest.TenantA
	r := a.call(op, http.MethodGet, "/api/v1/usage", "", "")
	require.Equal(t, http.StatusOK, r.status, r.raw)
	today := r.body["today"].(map[string]any)
	assert.InDelta(t, 3, today["model_calls"], 0)
	assert.InDelta(t, 330, today["tokens"], 0)
	assert.InDelta(t, 1500, today["cost_nano_usd"], 0)
	assert.InDelta(t, 1, r.body["active_runs"], 0)
	assert.Len(t, r.body["hours"], 4)
	assert.NotNil(t, r.body["updated_at"])

	other := a.call(operator, http.MethodGet, "/api/v1/usage", "", "")
	assert.InDelta(t, 0, other.body["today"].(map[string]any)["cost_nano_usd"], 0, "R7: another tenant's operator sees nothing of it")
	assert.Equal(t, http.StatusForbidden, a.call(alice, http.MethodGet, "/api/v1/usage", "", "").status)

	counts, err := usage.CountByState(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, counts[model.StateQueued])
	assert.Contains(t, counts, model.StatePaused, "states without runs are reported as zero")
}
