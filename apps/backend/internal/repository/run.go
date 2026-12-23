package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

var (
	// ErrNotClaimable means that another worker has the run, or that it is not waiting for one.
	ErrNotClaimable = errors.New("run is not claimable")
	// ErrLeaseLost means that nothing was written, because this worker no longer holds the run.
	ErrLeaseLost         = errors.New("lease lost")
	ErrInvalidTransition = errors.New("invalid state transition")
)

// redispatchAfter is how long a queued run may wait before its message is sent again.
const redispatchAfter = 10 * time.Second

// spentActiveMS adds the time since the last commit. A silent worker is charged up to the end of its lease.
const spentActiveMS = `active_ms + greatest(0, extract(epoch FROM
	least(clock_timestamp(), lease_expires_at) - active_since) * 1000)::bigint`

// RunRepository holds what workers do to a run.
type RunRepository struct {
	db    *database.Database
	clock clock.Clock
	ids   idgen.Generator
}

func NewRunRepository(db *database.Database, clk clock.Clock, ids idgen.Generator) *RunRepository {
	return &RunRepository{db: db, clock: clk, ids: ids}
}

// Claim gives a queued run to one worker and loads its latest checkpoint.
func (r *RunRepository) Claim(ctx context.Context, tenantID string, id uuid.UUID, owner string, ttl time.Duration) (*model.Run, error) {
	run := &model.Run{Owner: owner}
	now := r.clock.Now()
	err := r.db.WithTenant(ctx, tenantID, func(tx pgx.Tx) error {
		var activeMS int64
		var queuedAt time.Time
		// The first claim has token 1 and is the only one that adds an event.
		err := tx.QueryRow(ctx, `
			UPDATE executions SET state = 'RUNNING', version = version + 1, updated_at = $5,
				lease_owner = $3, lease_token = lease_token + 1, lease_expires_at = clock_timestamp() + $4,
				active_since = clock_timestamp(), last_event_seq = last_event_seq + (lease_token = 0)::int
			WHERE tenant_id = $1 AND id = $2 AND state = 'QUEUED'
			RETURNING `+executionColumns+progressColumns+`, lease_token, active_ms, queued_at`,
			tenantID, id, owner, ttl, now).
			Scan(append(executionFields(&run.Execution), &run.LeaseToken, &activeMS, &queuedAt)...)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotClaimable
		}
		if err != nil {
			return fmt.Errorf("claim run: %w", err)
		}
		run.ActiveTime = time.Duration(activeMS) * time.Millisecond
		run.QueuedFor = max(0, now.Sub(queuedAt))

		if run.LeaseToken == 1 {
			batch := &pgx.Batch{}
			if err = queueEvents(batch, &run.Execution, []model.NewEvent{{Type: model.EventExecutionStarted}}, run.LastEventSeq, now); err != nil {
				return err
			}
			if err = tx.SendBatch(ctx, batch).Close(); err != nil {
				return fmt.Errorf("store event: %w", err)
			}
		}
		err = tx.QueryRow(ctx, `SELECT data FROM checkpoints WHERE tenant_id = $1 AND execution_id = $2 ORDER BY seq DESC LIMIT 1`,
			tenantID, id).Scan(&run.Checkpoint)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("load checkpoint: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return run, nil
}

// stateEvents are added to every transition into these states, so none can be forgotten.
var stateEvents = map[model.State]string{
	model.StateQueued:    model.EventExecutionQueued,
	model.StatePaused:    model.EventExecutionPaused,
	model.StateCompleted: model.EventExecutionCompleted,
	model.StateFailed:    model.EventExecutionFailed,
	model.StateCancelled: model.EventExecutionCancelled,
	model.StateTimedOut:  model.EventExecutionTimedOut,
}

func stateEvent(state model.State, errorCode string) model.NewEvent {
	e := model.NewEvent{Type: stateEvents[state]}
	if errorCode != "" {
		e.Data = map[string]string{"error_code": errorCode}
	}
	return e
}

// Commit stores one step and brings run up to date. It returns ErrLeaseLost, and writes nothing, unless
// this worker's lease is still valid and run is the latest version. After any other error it is unknown
// whether the commit was stored; calling it again is safe, because the version check rejects a second one.
func (r *RunRepository) Commit(ctx context.Context, run *model.Run, c *model.Commit, ttl time.Duration) error {
	if c.State != run.State && !model.CanTransition(run.State, c.State) {
		return fmt.Errorf("%w: %s to %s", ErrInvalidTransition, run.State, c.State)
	}
	next := *run
	now := r.clock.Now()
	next.State, next.Version, next.UpdatedAt = c.State, run.Version+1, now
	events := c.Events
	if c.Step != nil {
		next.Steps++
		kind := model.EventStepCompleted
		next.Failures = 0
		if c.Step.Failed {
			kind = model.EventStepFailed
			next.Failures = run.Failures + 1
		}
		events = append(events[:len(events):len(events)],
			model.NewEvent{Type: kind, Data: map[string]any{"step": next.Steps, "kind": c.Step.Kind}})
	}
	if c.State != run.State && stateEvents[c.State] != "" {
		events = append(events[:len(events):len(events)], stateEvent(c.State, c.ErrorCode))
	}
	next.LastEventSeq += int64(len(events))
	next.Result, next.ErrorCode = c.Result, c.ErrorCode
	if c.State.Terminal() {
		next.FinishedAt = &now
	}
	if c.Checkpoint != nil {
		next.Checkpoint = c.Checkpoint
	}

	err := r.db.WithTenant(ctx, run.TenantID, func(tx pgx.Tx) error {
		var activeMS int64
		// This must stay the first statement. It is the fence, and its row lock keeps the scheduler from
		// taking the run before the transaction ends.
		// A pause that was withdrawn in the meantime also matches no row; the run is then recovered.
		err := tx.QueryRow(ctx, `
			UPDATE executions SET state = $6, version = version + 1, updated_at = $7,
				lease_owner = CASE WHEN $8 THEN lease_owner END,
				lease_expires_at = CASE WHEN $8 THEN clock_timestamp() + $9 END,
				active_ms = `+spentActiveMS+`, active_since = CASE WHEN $8 THEN clock_timestamp() END,
				steps = $10, failures = $11, recoveries = CASE WHEN $12 THEN 0 ELSE recoveries END,
				last_event_seq = $13, result = $14, error_code = $15, finished_at = $16,
				queued_at = CASE WHEN $6 = 'QUEUED' THEN $7 ELSE queued_at END,
				redispatch_at = CASE WHEN $6 = 'QUEUED' THEN $17 ELSE redispatch_at END,
				redispatches = 0,
				pause_requested = pause_requested AND $6 <> 'PAUSED'
			WHERE tenant_id = $1 AND id = $2 AND version = $3 AND lease_token = $4 AND lease_owner = $5
				AND lease_expires_at > clock_timestamp() AND ($6 <> 'PAUSED' OR pause_requested)
			RETURNING active_ms, cancel_requested, pause_requested`,
			run.TenantID, run.ID, run.Version, run.LeaseToken, run.Owner,
			string(c.State), now, c.State.Held(), ttl,
			next.Steps, next.Failures, c.Checkpoint != nil,
			next.LastEventSeq, c.Result, c.ErrorCode, next.FinishedAt, now.Add(redispatchAfter),
		).Scan(&activeMS, &next.CancelRequested, &next.PauseRequested)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrLeaseLost
		}
		if err != nil {
			return fmt.Errorf("commit run: %w", err)
		}
		next.ActiveTime = time.Duration(activeMS) * time.Millisecond

		batch := &pgx.Batch{}
		if c.Step != nil {
			state := "DONE"
			if c.Step.Failed {
				state = "FAILED"
			}
			batch.Queue(`INSERT INTO execution_steps (tenant_id, execution_id, seq, kind, state, worker, started_at, finished_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`, run.TenantID, run.ID, next.Steps, c.Step.Kind, state, run.Owner, c.Step.StartedAt, now)
		}
		if c.Checkpoint != nil {
			batch.Queue(`INSERT INTO checkpoints (tenant_id, execution_id, seq, data, created_at) VALUES ($1, $2, $3, $4, $5)`,
				run.TenantID, run.ID, next.Steps, c.Checkpoint, now)
		}
		if err = queueEvents(batch, &run.Execution, events, run.LastEventSeq+1, now); err != nil {
			return err
		}
		if c.State == model.StateQueued {
			outboxID, err := r.ids.New()
			if err != nil {
				return fmt.Errorf("create outbox id: %w", err)
			}
			if err = queueDispatch(batch, run.TenantID, run.ID, outboxID, now); err != nil {
				return err
			}
		}
		if err = tx.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("store step: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	*run = next
	return nil
}

// Renew extends the leases that this worker still holds, for all tenants, and returns their runs.
func (r *RunRepository) Renew(ctx context.Context, owner string, leases []model.Lease, ttl time.Duration) ([]uuid.UUID, error) {
	ids, tokens := make([]uuid.UUID, len(leases)), make([]int64, len(leases))
	for i, l := range leases {
		ids[i], tokens[i] = l.ExecutionID, l.Token
	}
	rows, err := r.db.Pool.Query(ctx, `SELECT renew_leases($1, $2, $3, $4)`, owner, ids, tokens, ttl)
	if err != nil {
		return nil, fmt.Errorf("renew leases: %w", err)
	}
	held, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, fmt.Errorf("renew leases: %w", err)
	}
	return held, nil
}

func queueEvents(batch *pgx.Batch, e *model.Execution, events []model.NewEvent, firstSeq int64, at time.Time) error {
	for i, event := range events {
		data := []byte("{}")
		if event.Data != nil {
			var err error
			if data, err = json.Marshal(event.Data); err != nil {
				return fmt.Errorf("encode event: %w", err)
			}
		}
		batch.Queue(`INSERT INTO execution_events (tenant_id, execution_id, seq, type, data, created_at) VALUES ($1, $2, $3, $4, $5, $6)`,
			e.TenantID, e.ID, firstSeq+int64(i), event.Type, data, at)
	}
	return nil
}

func queueDispatch(batch *pgx.Batch, tenantID string, id, outboxID uuid.UUID, at time.Time) error {
	payload, err := json.Marshal(model.DispatchPayload{TenantID: tenantID, ExecutionID: id})
	if err != nil {
		return fmt.Errorf("encode dispatch: %w", err)
	}
	batch.Queue(`INSERT INTO outbox (id, tenant_id, kind, payload, available_at) VALUES ($1, $2, $3, $4, $5)`,
		outboxID, tenantID, model.OutboxDispatch, payload, at)
	return nil
}
