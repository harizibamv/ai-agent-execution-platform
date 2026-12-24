//go:build failure

// Package system breaks a real deployment: containers are killed, frozen and restarted while runs are active.
package system

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing/stack"
)

type platform struct {
	db     *pgxpool.Pool
	client *http.Client
	issuer *auth.LocalIssuer
	next   int
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := stack.Docker(t.Context(), args...)
	require.NoError(t, err)
	return out
}

func start(t *testing.T) *platform {
	t.Cleanup(func() { require.NoError(t, stack.Down(context.Background())) })
	require.NoError(t, stack.Up(t.Context()))
	db, err := pgxpool.New(t.Context(), stack.Postgres)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	issuer, err := stack.Issuer()
	require.NoError(t, err)
	s := &platform{db: db, client: &http.Client{Timeout: 5 * time.Second}, issuer: issuer}
	s.until(t, time.Minute, "the API is ready", func() bool {
		return s.call(t, "lead", auth.RoleSupportLead, http.MethodGet, "/approvals", nil, "", nil) == nil
	})
	return s
}

func (s *platform) until(t *testing.T, limit time.Duration, what string, done func() bool) {
	t.Helper()
	require.Eventually(t, done, limit, 250*time.Millisecond, what)
}

func (s *platform) call(t *testing.T, user string, role auth.Role, method, path string, body any, key string, out any) error {
	t.Helper()
	data, err := json.Marshal(body)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), method, stack.API+path, bytes.NewReader(data))
	require.NoError(t, err)
	token, err := s.issuer.Issue(auth.Identity{TenantID: "demo", UserID: user, Role: role}, time.Hour)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 {
		return fmt.Errorf("%s %s: status %d", method, path, res.StatusCode)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}

type run struct {
	id     uuid.UUID
	order  string
	amount int64
}

// submit creates runs as a client would: it repeats a failed request with the same key.
func (s *platform) submit(t *testing.T, n int) []run {
	t.Helper()
	runs := make([]run, n)
	for i := range runs {
		s.next++
		late, amount := 40, int64(35_000)
		if s.next%2 == 0 {
			late, amount = 90, 70_000 // needs an approval
		}
		user := fmt.Sprintf("c%d", s.next%20)
		runs[i] = run{order: fmt.Sprintf("ord_late%d_%s_%d", late, user, s.next), amount: amount}
		body := map[string]any{"agent": "support-resolution", "input": map[string]string{"order_id": runs[i].order, "message": "My order was late."}}
		var created struct {
			ID uuid.UUID `json:"execution_id"`
		}
		s.until(t, time.Minute, "submit "+runs[i].order, func() bool {
			return s.call(t, user, auth.RoleCustomer, http.MethodPost, "/executions", body, "key-"+runs[i].order, &created) == nil
		})
		runs[i].id = created.ID
	}
	return runs
}

// finish approves every waiting refund until all runs have ended, then checks the money. It returns how many
// runs lost their worker.
func (s *platform) finish(t *testing.T, runs []run) int {
	t.Helper()
	ids := make([]uuid.UUID, len(runs))
	for i, r := range runs {
		ids[i] = r.id
	}
	s.until(t, 2*time.Minute, "all runs end", func() bool {
		var page struct {
			Data []struct {
				ID   uuid.UUID `json:"approval_id"`
				Hash string    `json:"args_hash"`
			} `json:"data"`
		}
		if s.call(t, "lead", auth.RoleSupportLead, http.MethodGet, "/approvals?state=REQUESTED&limit=100", nil, "", &page) == nil {
			for _, a := range page.Data {
				_ = s.call(t, "lead", auth.RoleSupportLead, http.MethodPost, "/approvals/"+a.ID.String()+"/decision",
					map[string]string{"decision": "approve", "args_hash": a.Hash, "reason": "verified"}, "", nil) // the next round repeats a failure
			}
		}
		var open int
		err := s.db.QueryRow(t.Context(), "SELECT count(*) FROM executions WHERE id = ANY($1) AND finished_at IS NULL", ids).Scan(&open)
		return err == nil && open == 0
	})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, stack.Fakes+"/refunds", nil)
	require.NoError(t, err)
	res, err := s.client.Do(req)
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()
	var paid struct {
		Refunds []struct {
			Refund struct {
				Order  string `json:"order_id"`
				Amount int64  `json:"amount_paise"`
			} `json:"refund"`
		} `json:"refunds"`
	}
	require.NoError(t, json.NewDecoder(res.Body).Decode(&paid))
	amounts := map[string][]int64{}
	for _, r := range paid.Refunds {
		amounts[r.Refund.Order] = append(amounts[r.Refund.Order], r.Refund.Amount)
	}
	recovered, apologies, slowest := 0, 0, 0.0
	for _, r := range runs {
		var state, code string
		var recoveries, gaps int
		var seconds float64
		var recorded []int64 // refunds that the platform says were paid
		var proposed int     // refunds in any state
		var serviceFailed bool
		require.NoError(t, s.db.QueryRow(t.Context(), `
			SELECT state, coalesce(error_code, ''), (SELECT count(*) FROM execution_events WHERE execution_id = e.id AND type = 'execution.recovered'),
				extract(epoch FROM finished_at - created_at)::float8,
				(SELECT count(*) FROM (SELECT seq, row_number() OVER (ORDER BY seq) AS n FROM execution_events WHERE execution_id = e.id) x WHERE seq <> n),
				(SELECT array_agg(amount_paise) FROM tool_calls WHERE execution_id = e.id AND tool = 'issue_refund' AND state = 'SUCCEEDED'),
				(SELECT count(*) FROM tool_calls WHERE execution_id = e.id AND tool = 'issue_refund'),
				EXISTS (SELECT 1 FROM execution_events WHERE execution_id = e.id AND type = 'tool.failed')
			FROM executions e WHERE id = $1`, r.id).Scan(&state, &code, &recoveries, &seconds, &gaps, &recorded, &proposed, &serviceFailed))
		assert.Equal(t, "COMPLETED", state, "%s %s", r.order, code)
		assert.Equal(t, recorded, amounts[r.order], "%s: the provider paid what the platform recorded", r.order)
		// The fake services fail for some requests. When every retry of a lookup fails, the agent apologizes and
		// never proposes a refund. That is the only way to end without one.
		if proposed == 0 && serviceFailed {
			apologies++
		} else {
			assert.Equal(t, []int64{r.amount}, amounts[r.order], "%s is refunded exactly once", r.order)
		}
		assert.Zero(t, gaps, "events of %s", r.order)
		recovered, slowest = recovered+min(recoveries, 1), max(slowest, seconds)
	}
	assert.Less(t, apologies, len(runs)/2, "most runs get their refund")
	if !t.Failed() {
		t.Logf("%d runs completed, %d recovered from a silent worker, %d with one refund, %d with an apology because a service was down, slowest run %.1f s",
			len(runs), recovered, len(runs)-apologies, apologies, slowest)
	} else {
		logs, _ := stack.Compose(context.Background(), "logs", "--no-color", "--tail", "40", "worker", "scheduler")
		t.Log(logs)
	}
	return recovered
}

// active waits until workers hold runs, so that what happens next hits running work.
func (s *platform) active(t *testing.T, least int) {
	t.Helper()
	var n int
	var err error
	assert.Eventually(t, func() bool {
		err = s.db.QueryRow(t.Context(), "SELECT count(*) FROM executions WHERE lease_owner IS NOT NULL").Scan(&n)
		return err == nil && n >= least
	}, 30*time.Second, 100*time.Millisecond)
	if t.Failed() {
		logs, _ := stack.Compose(context.Background(), "logs", "--no-color", "--tail", "15")
		t.Fatalf("%d runs are active, want %d: %v\n%s", n, least, err, logs)
	}
}

func TestSystemSurvives(t *testing.T) {
	s := start(t)

	t.Run("killed workers", func(t *testing.T) {
		var runs []run
		for round := range 4 {
			runs = append(runs, s.submit(t, 20)...)
			s.active(t, 5)
			victim := stack.Container("worker", 1+round%2)
			docker(t, "kill", "--signal", "KILL", victim)
			docker(t, "start", victim)
		}
		assert.Positive(t, s.finish(t, runs), "a killed worker held runs")
	})
	for _, service := range []string{"redis", "postgres"} {
		t.Run("killed "+service, func(t *testing.T) {
			runs := s.submit(t, 30)
			s.active(t, 5)
			docker(t, "kill", "--signal", "KILL", stack.Container(service, 1))
			var wg sync.WaitGroup
			wg.Go(func() {
				time.Sleep(3 * time.Second) // the outage
				_, err := stack.Docker(t.Context(), "start", stack.Container(service, 1))
				assert.NoError(t, err)
			})
			runs = append(runs, s.submit(t, 10)...) // clients keep trying meanwhile
			wg.Wait()
			s.finish(t, runs)
		})
	}
	t.Run("R3 frozen worker", func(t *testing.T) {
		before := strings.Count(docker(t, "logs", stack.Container("worker", 1)), "lease lost")
		runs := s.submit(t, 30)
		s.active(t, 10)
		docker(t, "pause", stack.Container("worker", 1))
		assert.Positive(t, s.finish(t, runs), "the other worker takes over while this one is frozen")
		docker(t, "unpause", stack.Container("worker", 1))
		s.until(t, 30*time.Second, "the frozen worker's writes are rejected", func() bool {
			return strings.Count(docker(t, "logs", stack.Container("worker", 1)), "lease lost") > before
		})
		s.finish(t, runs) // nothing changed
	})
}
