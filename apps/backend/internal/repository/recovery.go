package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

// MaxRecoveries is how often a run may lose its worker without making progress in between.
const MaxRecoveries = 5

// RecoveryRepository repairs runs of every tenant. It needs the system role.
type RecoveryRepository struct {
	db    *database.Database
	clock clock.Clock
	ids   idgen.Generator
}

func NewRecoveryRepository(db *database.Database, clk clock.Clock, ids idgen.Generator) *RecoveryRepository {
	return &RecoveryRepository{db: db, clock: clk, ids: ids}
}

type Recovered struct {
	ExecutionID uuid.UUID
	TenantID    string
	State       model.State // QUEUED, or FAILED when it was recovered too often
	Recoveries  int
	Overdue     time.Duration // since the lease ended
}

// RecoverExpired queues runs whose workers stopped renewing the lease. SKIP LOCKED leaves runs alone
// that are committing right now, and lets several schedulers work at once.
func (r *RecoveryRepository) RecoverExpired(ctx context.Context, limit int) ([]Recovered, error) {
	var recovered []Recovered
	now := r.clock.Now()
	err := pgx.BeginFunc(ctx, r.db.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, tenant_id, state, last_event_seq, recoveries,
				(extract(epoch FROM clock_timestamp() - lease_expires_at) * 1000)::bigint FROM executions
			WHERE state IN ('RUNNING', 'WAITING_FOR_TOOL') AND lease_expires_at <= clock_timestamp()
			LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
		if err != nil {
			return fmt.Errorf("find expired leases: %w", err)
		}
		type expired struct {
			parkedRun
			Recoveries int
			OverdueMS  int64
		}
		list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[expired])
		if err != nil {
			return fmt.Errorf("find expired leases: %w", err)
		}
		batch := &pgx.Batch{}
		for _, e := range list {
			to, event := model.StateQueued, model.NewEvent{Type: model.EventExecutionRecovered}
			var errorCode string
			var finishedAt *time.Time
			if e.Recoveries >= MaxRecoveries {
				to, errorCode, finishedAt = model.StateFailed, model.ErrorRecoveryExhausted, &now
				event = stateEvent(to, errorCode)
			}
			if !model.CanTransition(e.State, to) {
				return fmt.Errorf("%w: %s to %s", ErrInvalidTransition, e.State, to)
			}
			batch.Queue(insertLostCall+` SELECT gen_random_uuid(), tenant_id, id, steps + 1, 'unknown', $2, reserved_tokens, 0, 0, 0,
				reserved_cost_nano_usd, 0, $3 FROM executions WHERE id = $1 AND reserved_tokens > 0`, e.ID, model.PurposeLost, now)
			batch.Queue(`
				UPDATE executions SET state = $2, version = version + 1, updated_at = $3, recoveries = recoveries + 1,
					active_ms = `+spentActiveMS+`, active_since = NULL, lease_owner = NULL, lease_expires_at = NULL,
					model_calls = model_calls + (reserved_tokens > 0)::int, tokens_used = tokens_used + reserved_tokens,
					cost_used_nano_usd = cost_used_nano_usd + reserved_cost_nano_usd, reserved_tokens = 0, reserved_cost_nano_usd = 0,
					last_event_seq = $4, error_code = $5, finished_at = $6, queued_at = $3, redispatch_at = $7, redispatches = 0
				WHERE id = $1`, e.ID, string(to), now, e.LastEventSeq+1, errorCode, finishedAt, now.Add(redispatchAfter))
			run := &model.Execution{ID: e.ID, TenantID: e.TenantID}
			if err = queueEvents(batch, run, []model.NewEvent{event}, e.LastEventSeq+1, now); err != nil {
				return err
			}
			if to == model.StateQueued {
				outboxID, err := r.ids.New()
				if err != nil {
					return fmt.Errorf("create outbox id: %w", err)
				}
				if err = queueDispatch(batch, e.TenantID, e.ID, outboxID, now); err != nil {
					return err
				}
			}
			recovered = append(recovered, Recovered{ExecutionID: e.ID, TenantID: e.TenantID, State: to, Recoveries: e.Recoveries + 1,
				Overdue: time.Duration(e.OverdueMS) * time.Millisecond})
		}
		if err = tx.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("recover runs: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return recovered, nil
}

// Redispatch sends the message of queued runs again, in case Redis lost it. The wait doubles each time, so
// runs that only wait for a free worker do not flood the queue. It does nothing while the relay is behind.
func (r *RecoveryRepository) Redispatch(ctx context.Context, limit int) (int, error) {
	now := r.clock.Now()
	var sent int
	err := pgx.BeginFunc(ctx, r.db.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			UPDATE executions SET redispatches = redispatches + 1,
				redispatch_at = $1::timestamptz + $2::interval * power(2, least(redispatches + 1, 6))
			WHERE id IN (
				SELECT id FROM executions WHERE state = 'QUEUED' AND redispatch_at <= $1
					AND NOT EXISTS (SELECT 1 FROM outbox WHERE available_at <= $1::timestamptz - interval '5 seconds')
				LIMIT $3 FOR UPDATE SKIP LOCKED)
			RETURNING id, tenant_id`, now, redispatchAfter, limit)
		if err != nil {
			return fmt.Errorf("find lost dispatches: %w", err)
		}
		type lost struct {
			ID       uuid.UUID
			TenantID string
		}
		list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[lost])
		if err != nil {
			return fmt.Errorf("find lost dispatches: %w", err)
		}
		batch := &pgx.Batch{}
		for _, e := range list {
			outboxID, err := r.ids.New()
			if err != nil {
				return fmt.Errorf("create outbox id: %w", err)
			}
			if err = queueDispatch(batch, e.TenantID, e.ID, outboxID, now); err != nil {
				return err
			}
		}
		if err = tx.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("dispatch again: %w", err)
		}
		sent = len(list)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return sent, nil
}

// StopParked ends runs that no worker holds and that are too old, or whose cancel request came too late
// for the worker to see. Runs that a worker holds have their own time limit.
func (r *RecoveryRepository) StopParked(ctx context.Context, createdBefore time.Time, limit int) (int, error) {
	now := r.clock.Now()
	var stopped int
	err := pgx.BeginFunc(ctx, r.db.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, tenant_id, state, last_event_seq, cancel_requested FROM executions
			WHERE state IN ('QUEUED', 'PAUSED', 'WAITING_FOR_APPROVAL') AND (created_at < $1 OR cancel_requested)
				AND open_operation IS NULL
			LIMIT $2 FOR UPDATE SKIP LOCKED`, createdBefore, limit)
		if err != nil {
			return fmt.Errorf("find parked runs: %w", err)
		}
		type parked struct {
			parkedRun
			Cancel bool
		}
		list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[parked])
		if err != nil {
			return fmt.Errorf("find parked runs: %w", err)
		}
		batch := &pgx.Batch{}
		for _, e := range list {
			to, errorCode := model.StateTimedOut, model.ErrorTooOld
			if e.Cancel {
				to, errorCode = model.StateCancelled, ""
			}
			if err = queueMove(batch, e.parkedRun, to, errorCode, uuid.Nil, now); err != nil {
				return err
			}
		}
		if err = tx.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("stop parked runs: %w", err)
		}
		stopped = len(list)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return stopped, nil
}
