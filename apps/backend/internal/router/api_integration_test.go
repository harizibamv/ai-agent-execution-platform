//go:build integration

package router

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/agent"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/notify"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/server"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

type api struct {
	t      *testing.T
	db     *apptest.DB
	url    string
	issuer *auth.LocalIssuer
	clock  *clock.Fake
}

func newAPI(t *testing.T, client *redis.Client) *api {
	t.Helper()
	db := apptest.NewDB(t)
	clk := clock.NewFake(time.Now())
	issuer, err := auth.NewLocalIssuer(db.Config, clk)
	require.NoError(t, err)
	log := zerolog.Nop()
	s := &server.Server{Config: db.Config, Logger: &log, DB: db.App, Redis: client, Metrics: telemetry.NewMetrics()}
	ts := httptest.NewServer(NewAPI(s, notify.NewHub(client), issuer, clk, idgen.V7{}))
	t.Cleanup(ts.Close)
	return &api{t: t, db: db, url: ts.URL, issuer: issuer, clock: clk}
}

type reply struct {
	status int
	header http.Header
	body   map[string]any
	raw    string
}

func (a *api) call(who auth.Identity, method, path, key, body string) reply {
	a.t.Helper()
	token, err := a.issuer.Issue(who, time.Hour)
	require.NoError(a.t, err)
	req, err := http.NewRequestWithContext(a.t.Context(), method, a.url+path, strings.NewReader(body))
	require.NoError(a.t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := http.DefaultClient.Do(req)
	require.NoError(a.t, err)
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(res.Body)
	require.NoError(a.t, err)
	r := reply{status: res.StatusCode, header: res.Header, raw: string(raw)}
	require.NoError(a.t, json.Unmarshal(raw, &r.body), r.raw)
	return r
}

func (a *api) submit(who auth.Identity, key, message string) reply {
	a.t.Helper()
	return a.call(who, http.MethodPost, "/api/v1/executions", key,
		fmt.Sprintf(`{"agent":"support-resolution","input":{"order_id":"ord_1","message":%q}}`, message))
}

func (a *api) count(table string) (n int) {
	a.t.Helper()
	require.NoError(a.t, a.db.Owner.Pool.QueryRow(a.t.Context(), "SELECT count(*) FROM "+pgx.Identifier{table}.Sanitize()).Scan(&n))
	return n
}

var (
	alice    = auth.Identity{TenantID: apptest.TenantA, UserID: "alice", Role: auth.RoleCustomer}
	amir     = auth.Identity{TenantID: apptest.TenantA, UserID: "amir", Role: auth.RoleCustomer}
	agentA   = auth.Identity{TenantID: apptest.TenantA, UserID: "agent", Role: auth.RoleSupportAgent}
	bob      = auth.Identity{TenantID: apptest.TenantB, UserID: "bob", Role: auth.RoleCustomer}
	operator = auth.Identity{TenantID: apptest.TenantB, UserID: "op", Role: auth.RoleOperator}
)

func TestSubmitStoresRunEventAndOutboxTogether(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	r := a.submit(alice, "k1", "late")
	require.Equal(t, http.StatusAccepted, r.status, r.raw)
	assert.Equal(t, "QUEUED", r.body["state"])
	for _, table := range []string{"executions", "execution_events", "outbox", "idempotency_keys"} {
		assert.Equal(t, 1, a.count(table), table)
	}
	got := a.call(alice, http.MethodGet, "/api/v1/executions/"+r.body["execution_id"].(string), "", "")
	assert.Equal(t, http.StatusOK, got.status)
	assert.Equal(t, "ord_1", got.body["order_id"])
}

func TestSubmitWorksWithoutRedis(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.DeadRedis(t))
	assert.Equal(t, http.StatusAccepted, a.submit(alice, "k1", "late").status)
	assert.Equal(t, 1, a.count("outbox"), "the run waits in the outbox")
	assert.Equal(t, http.StatusOK, a.call(alice, http.MethodGet, "/readyz", "", "").status, "Redis is not required")
}

func TestSubmitRejectsBadRequests(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	valid := `{"agent":"support-resolution","input":{"order_id":"o","message":"m"}}`
	cases := []struct {
		name, key, body string
		who             auth.Identity
		status          int
	}{
		{"no idempotency key", "", valid, alice, 400},
		{"tenant in body", "k", `{"tenant_id":"tenant-b","agent":"support-resolution","input":{"order_id":"o","message":"m"}}`, alice, 400},
		{"blank message", "k", `{"agent":"support-resolution","input":{"order_id":"o","message":"  "}}`, alice, 400},
		{"unknown agent", "k", `{"agent":"x","input":{"order_id":"o","message":"m"}}`, alice, 400},
		{"too large", "k", `{"agent":"` + strings.Repeat("x", 20<<10) + `"}`, alice, 413},
		{"message over its token budget", "k", `{"agent":"support-resolution","input":{"order_id":"o","message":"` + strings.Repeat("x", 3*agent.MaxMessageTokens+1) + `"}}`, alice, 400},
		{"role may not submit", "k", valid, operator, 403},
		{"unknown tenant", "k", valid, auth.Identity{TenantID: "ghost", UserID: "u", Role: auth.RoleCustomer}, 403},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := a.call(tc.who, http.MethodPost, "/api/v1/executions", tc.key, tc.body)
			assert.Equal(t, tc.status, r.status, r.raw)
		})
	}
	assert.Equal(t, 0, a.count("executions"))
	assert.Equal(t, 0, a.count("idempotency_keys"))
}

func TestLimitsCanOnlyBeLowered(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	r := a.call(alice, http.MethodPost, "/api/v1/executions", "k",
		`{"agent":"support-resolution","input":{"order_id":"o","message":"m"},"limits":{"max_steps":3,"max_tokens":999999999}}`)
	require.Equal(t, http.StatusAccepted, r.status, r.raw)
	limits := a.call(alice, http.MethodGet, "/api/v1/executions/"+r.body["execution_id"].(string), "", "").body["limits"].(map[string]any)
	assert.EqualValues(t, 3, limits["max_steps"])
	assert.EqualValues(t, 60_000, limits["max_tokens"])
}

func TestAuthenticationIsRequired(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	for _, header := range []string{"", "Bearer", "Bearer not-a-token", "Basic abc"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, a.url+"/api/v1/executions", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", header)
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_ = res.Body.Close()
		assert.Equal(t, http.StatusUnauthorized, res.StatusCode, header)
	}
}

func TestR7_OtherTenantsRunsLookNonexistent(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	id := a.submit(alice, "k1", "late").body["execution_id"].(string)

	missing := a.call(bob, http.MethodGet, "/api/v1/executions/"+uuid.NewString(), "", "")
	for name, who := range map[string]auth.Identity{"other tenant": bob, "other tenant's operator": operator, "other customer": amir} {
		got := a.call(who, http.MethodGet, "/api/v1/executions/"+id, "", "")
		assert.Equal(t, http.StatusNotFound, got.status, name)
		assert.Equal(t, missing.raw, got.raw, "%s must see the same answer as for a missing run", name)
		assert.Empty(t, a.call(who, http.MethodGet, "/api/v1/executions", "", "").body["data"], name)
	}
	assert.Equal(t, http.StatusOK, a.call(agentA, http.MethodGet, "/api/v1/executions/"+id, "", "").status, "own tenant's staff")

	// Another tenant can use the same key without a conflict, which would reveal that it exists.
	other := a.submit(bob, "k1", "something else")
	assert.Equal(t, http.StatusAccepted, other.status)
	assert.Empty(t, other.header.Get("Idempotent-Replayed"))
}

// These statements have no tenant filter on purpose. Only row-level security protects them.
func TestR7_RowLevelSecurityWithoutTenantFilter(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	require.Equal(t, http.StatusAccepted, a.submit(alice, "k1", "late").status)
	require.Equal(t, http.StatusAccepted, a.submit(bob, "k1", "late").status)
	ctx := t.Context()

	for _, table := range []string{"executions", "execution_events", "idempotency_keys"} {
		var n int
		require.NoError(t, a.db.App.WithTenant(ctx, apptest.TenantB, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n)
		}))
		assert.Equal(t, 1, n, "%s: only the tenant's own row", table)
		require.NoError(t, a.db.App.Pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n))
		assert.Equal(t, 0, n, "%s: no tenant set means no rows", table)
	}
	require.NoError(t, a.db.App.WithTenant(ctx, apptest.TenantB, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE executions SET agent = 'hacked'")
		assert.EqualValues(t, 1, tag.RowsAffected())
		return err
	}))
	a.db.Exec(t, `INSERT INTO llm_calls SELECT gen_random_uuid(), tenant_id, id, 1, 'fake', 'plan', 1, 0, 0, 1, 1, 1, now() FROM executions`)
	require.NoError(t, a.db.App.WithTenant(ctx, apptest.TenantB, func(tx pgx.Tx) error {
		var n int
		err := tx.QueryRow(ctx, "SELECT count(*) FROM llm_calls").Scan(&n)
		assert.Equal(t, 1, n, "llm_calls: only the tenant's own row")
		return err
	}))
	require.NoError(t, repository.NewUsageRepository(a.db.System, clock.System{}).Refresh(ctx))
	for _, table := range []string{"usage_hourly", "tenant_usage", "tenants"} {
		assert.GreaterOrEqual(t, a.count(table), 2, table)
		require.NoError(t, a.db.App.WithTenant(ctx, apptest.TenantB, func(tx pgx.Tx) error {
			var n int
			err := tx.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n)
			assert.Equal(t, 1, n, "%s: only the tenant's own row", table)
			return err
		}))
	}
	err := a.db.App.WithTenant(ctx, apptest.TenantB, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO outbox VALUES ($1, $2, 'x', '{}', now())`, uuid.New(), apptest.TenantA)
		return err
	})
	require.ErrorContains(t, err, "row-level security")
	_, err = a.db.App.Pool.Exec(ctx, "SELECT count(*) FROM execution_events_default")
	require.ErrorContains(t, err, "permission denied", "partitions cannot be read directly")
}

func TestR8_SameKeyAndBodyReturnsSameRun(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	first := a.submit(alice, "k1", "late")
	again := a.call(alice, http.MethodPost, "/api/v1/executions", "k1",
		`{ "input": {"message":"late",  "order_id":"ord_1"}, "agent":"support-resolution" }`)
	assert.Equal(t, http.StatusAccepted, again.status)
	assert.Equal(t, first.body["execution_id"], again.body["execution_id"], "spacing and field order do not matter")
	assert.Equal(t, "true", again.header.Get("Idempotent-Replayed"))
	assert.Equal(t, 1, a.count("executions"))
	assert.Equal(t, 1, a.count("outbox"))
}

func TestR8_SameKeyDifferentBodyConflicts(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	a.submit(alice, "k1", "late")
	r := a.submit(alice, "k1", "missing item")
	assert.Equal(t, http.StatusConflict, r.status)
	assert.Equal(t, "IDEMPOTENCY_CONFLICT", r.body["code"])
	assert.Equal(t, 1, a.count("executions"))
}

func TestR8_ConcurrentIdenticalRequestsCreateOneRun(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	const n = 50
	ids := make([]any, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			r := a.submit(alice, "k1", "late")
			assert.Equal(t, http.StatusAccepted, r.status, r.raw)
			ids[i] = r.body["execution_id"]
		})
	}
	wg.Wait()
	for _, id := range ids {
		assert.Equal(t, ids[0], id)
	}
	assert.Equal(t, 1, a.count("executions"))
	assert.Equal(t, 1, a.count("outbox"))
}

func TestR8_ExpiredKeyStartsANewRun(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	first := a.submit(alice, "k1", "late")
	a.clock.Advance(8 * 24 * time.Hour)
	second := a.submit(alice, "k1", "late")
	assert.Equal(t, http.StatusAccepted, second.status, second.raw)
	assert.NotEqual(t, first.body["execution_id"], second.body["execution_id"])
}

func TestListPagesThroughEveryRunOnce(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	var want []string
	for i := range 5 {
		want = append([]string{a.submit(alice, fmt.Sprint("k", i), "late").body["execution_id"].(string)}, want...)
	}
	a.submit(amir, "k", "late")
	var got []string
	path := "/api/v1/executions?limit=2&state=QUEUED"
	for cursor := ""; ; {
		page := a.call(alice, http.MethodGet, path+cursor, "", "")
		require.Equal(t, http.StatusOK, page.status, page.raw)
		for _, item := range page.body["data"].([]any) {
			got = append(got, item.(map[string]any)["execution_id"].(string))
		}
		next, ok := page.body["next_cursor"].(string)
		if !ok {
			break
		}
		cursor = "&cursor=" + next
	}
	assert.Equal(t, want, got)
	assert.Len(t, a.call(agentA, http.MethodGet, "/api/v1/executions", "", "").body["data"], 6, "staff see the whole tenant")
	assert.Empty(t, a.call(alice, http.MethodGet, "/api/v1/executions?state=FAILED", "", "").body["data"])
	assert.Equal(t, http.StatusBadRequest, a.call(alice, http.MethodGet, "/api/v1/executions?limit=101", "", "").status)
}

func TestHealthSeparatesLivenessFromReadiness(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	assert.Equal(t, http.StatusOK, a.call(alice, http.MethodGet, "/readyz", "", "").status)
	a.db.App.Close()
	assert.Equal(t, http.StatusServiceUnavailable, a.call(alice, http.MethodGet, "/readyz", "", "").status)
	assert.Equal(t, http.StatusOK, a.call(alice, http.MethodGet, "/healthz", "", "").status, "a dead database does not make the process unhealthy")
}

func (a *api) state(id string) string {
	a.t.Helper()
	return a.call(agentA, http.MethodGet, "/api/v1/executions/"+id, "", "").body["state"].(string)
}

func TestCancelPauseAndResume(t *testing.T) {
	t.Parallel()
	a := newAPI(t, apptest.NewRedis(t))
	operatorA := auth.Identity{TenantID: apptest.TenantA, UserID: "op", Role: auth.RoleOperator}
	do := func(who auth.Identity, id, action string) reply {
		return a.call(who, http.MethodPost, "/api/v1/executions/"+id+"/"+action, "", "")
	}
	id := a.submit(alice, "k1", "late").body["execution_id"].(string)

	for _, action := range []string{"cancel", "pause", "resume"} {
		assert.Equal(t, http.StatusNotFound, do(operator, id, action).status, "R7: other tenant's operator, %s", action)
	}
	assert.Equal(t, http.StatusNotFound, do(amir, id, "cancel").status, "another customer")
	assert.Equal(t, http.StatusForbidden, do(alice, id, "pause").status)
	assert.Equal(t, http.StatusForbidden, do(agentA, id, "cancel").status)
	assert.Equal(t, http.StatusConflict, do(operatorA, id, "resume").status, "it is not paused")

	paused := do(operatorA, id, "pause")
	assert.Equal(t, http.StatusAccepted, paused.status, paused.raw)
	assert.Equal(t, true, paused.body["pause_requested"], "a worker pauses it when it is claimed")
	assert.Equal(t, http.StatusAccepted, do(operatorA, id, "resume").status, "withdraws the request")

	a.db.Exec(t, "UPDATE executions SET state = 'RUNNING' WHERE id = $1", id)
	a.db.Exec(t, "UPDATE executions SET state = 'PAUSED' WHERE id = $1", id)
	a.db.Exec(t, "DELETE FROM outbox")
	assert.Equal(t, http.StatusAccepted, do(operatorA, id, "resume").status)
	assert.Equal(t, "QUEUED", a.state(id))
	assert.Equal(t, 1, a.count("outbox"))

	a.db.Exec(t, "UPDATE executions SET state = 'RUNNING' WHERE id = $1", id)
	running := do(alice, id, "cancel")
	assert.Equal(t, http.StatusAccepted, running.status, running.raw)
	assert.Equal(t, "RUNNING", running.body["state"], "the worker finishes its step first")
	assert.Equal(t, true, running.body["cancel_requested"])

	other := a.submit(alice, "k2", "late").body["execution_id"].(string)
	assert.Equal(t, "CANCELLED", do(alice, other, "cancel").body["state"], "nobody holds it, so it ends at once")
	assert.Equal(t, http.StatusAccepted, do(alice, other, "cancel").status, "repeating a cancel is harmless")
	assert.Equal(t, http.StatusConflict, do(operatorA, other, "pause").status)
}
