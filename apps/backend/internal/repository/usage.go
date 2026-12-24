package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

// UsageRepository counts what tenants use.
type UsageRepository struct {
	db    *database.Database
	clock clock.Clock
}

func NewUsageRepository(db *database.Database, clk clock.Clock) *UsageRepository {
	return &UsageRepository{db: db, clock: clk}
}

func dayOf(now time.Time) time.Time { return now.UTC().Truncate(24 * time.Hour) }

// Refresh brings the usage of every tenant up to date. It needs the system role. When two schedulers call
// it at the same time, one of them does nothing.
func (r *UsageRepository) Refresh(ctx context.Context) error {
	now := r.clock.Now()
	return pgx.BeginFunc(ctx, r.db.Pool, func(tx pgx.Tx) error {
		var mine bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtext('refresh_usage'))`).Scan(&mine); err != nil {
			return fmt.Errorf("lock usage: %w", err)
		}
		if !mine {
			return nil
		}
		// The last counted hour and the one before it are counted again, because calls are still being added.
		// After a pause of any length this also covers all hours that were missed.
		if _, err := tx.Exec(ctx, `
			INSERT INTO usage_hourly AS u (tenant_id, hour, model_calls, tokens, cost_nano_usd)
			SELECT tenant_id, date_trunc('hour', created_at, 'UTC'), count(*),
				sum(input_tokens + cache_read_tokens + cache_write_tokens + output_tokens), sum(cost_nano_usd)
			FROM llm_calls
			WHERE created_at >= (SELECT coalesce(max(hour), '-infinity') - interval '1 hour' FROM usage_hourly)
			GROUP BY 1, 2
			ON CONFLICT (tenant_id, hour) DO UPDATE
			SET model_calls = excluded.model_calls, tokens = excluded.tokens, cost_nano_usd = excluded.cost_nano_usd
			WHERE (u.model_calls, u.tokens, u.cost_nano_usd) IS DISTINCT FROM (excluded.model_calls, excluded.tokens, excluded.cost_nano_usd)`); err != nil {
			return fmt.Errorf("count hourly usage: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO tenant_usage (tenant_id, day, active_runs, model_calls, tokens, cost_nano_usd, updated_at)
			SELECT t.id, $1::date, coalesce(a.runs, 0), coalesce(h.calls, 0), coalesce(h.tokens, 0), coalesce(h.cost, 0), $2
			FROM tenants t
			LEFT JOIN (SELECT tenant_id, count(*) AS runs FROM executions
				WHERE state IN ('QUEUED', 'RUNNING', 'WAITING_FOR_TOOL') GROUP BY 1) a ON a.tenant_id = t.id
			LEFT JOIN (SELECT tenant_id, sum(model_calls) AS calls, sum(tokens) AS tokens, sum(cost_nano_usd) AS cost FROM usage_hourly
				WHERE hour >= $3 GROUP BY 1) h ON h.tenant_id = t.id
			ON CONFLICT (tenant_id) DO UPDATE SET day = excluded.day, active_runs = excluded.active_runs,
				model_calls = excluded.model_calls, tokens = excluded.tokens, cost_nano_usd = excluded.cost_nano_usd, updated_at = excluded.updated_at`,
			dayOf(now).Format(time.DateOnly), now, dayOf(now)); err != nil {
			return fmt.Errorf("count tenant usage: %w", err)
		}
		return nil
	})
}

// CountByState returns the number of runs in every state that is not final. It needs the system role.
func (r *UsageRepository) CountByState(ctx context.Context) (map[model.State]int, error) {
	counts := map[model.State]int{
		model.StateQueued: 0, model.StateRunning: 0, model.StateWaitingForTool: 0, model.StateWaitingForApproval: 0, model.StatePaused: 0,
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT state, count(*) FROM executions WHERE state IN ('QUEUED', 'RUNNING', 'WAITING_FOR_TOOL') GROUP BY 1
		UNION ALL
		SELECT state, count(*) FROM executions WHERE state IN ('PAUSED', 'WAITING_FOR_APPROVAL') GROUP BY 1`)
	if err != nil {
		return nil, fmt.Errorf("count runs: %w", err)
	}
	var state model.State
	var n int
	_, err = pgx.ForEachRow(rows, []any{&state, &n}, func() error {
		counts[state] = n
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("count runs: %w", err)
	}
	return counts, nil
}

// QuotaError means that the tenant has no room for another run.
type QuotaError struct{ Quota string }

func (e QuotaError) Error() string { return "quota exceeded: " + e.Quota }

// tenantUsage returns ErrUnknownTenant if the tenant does not exist.
func tenantUsage(ctx context.Context, tx pgx.Tx, tenantID string, now time.Time) (q model.Quota, u model.Usage, err error) {
	// Yesterday's use does not count, even if nothing has been counted today.
	err = tx.QueryRow(ctx, `
		SELECT t.max_active_runs, t.max_daily_cost_nano_usd, coalesce(u.active_runs, 0),
			CASE WHEN u.day = $2::date THEN u.model_calls ELSE 0 END, CASE WHEN u.day = $2::date THEN u.tokens ELSE 0 END,
			CASE WHEN u.day = $2::date THEN u.cost_nano_usd ELSE 0 END, u.updated_at
		FROM tenants t LEFT JOIN tenant_usage u ON u.tenant_id = t.id WHERE t.id = $1`,
		tenantID, dayOf(now).Format(time.DateOnly)).
		Scan(&q.MaxActiveRuns, &q.MaxDailyCostNanoUSD, &u.ActiveRuns, &u.ModelCalls, &u.Tokens, &u.CostNanoUSD, &u.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return q, u, ErrUnknownTenant
	}
	if err != nil {
		return q, u, fmt.Errorf("read tenant usage: %w", err)
	}
	return q, u, nil
}

// Get returns a tenant's quota, its usage and its last hours, from newest to oldest.
func (r *UsageRepository) Get(ctx context.Context, tenantID string, hours int) (q model.Quota, u model.Usage, list []model.HourlyUsage, err error) {
	now := r.clock.Now()
	err = r.db.WithTenant(ctx, tenantID, func(tx pgx.Tx) (err error) {
		if q, u, err = tenantUsage(ctx, tx, tenantID, now); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT hour, model_calls, tokens, cost_nano_usd FROM usage_hourly
			WHERE tenant_id = $1 AND hour > $2 ORDER BY hour DESC`, tenantID, now.Add(-time.Duration(hours)*time.Hour))
		if err != nil {
			return fmt.Errorf("read hourly usage: %w", err)
		}
		if list, err = pgx.CollectRows(rows, pgx.RowToStructByPos[model.HourlyUsage]); err != nil {
			return fmt.Errorf("read hourly usage: %w", err)
		}
		return nil
	})
	return q, u, list, err
}
