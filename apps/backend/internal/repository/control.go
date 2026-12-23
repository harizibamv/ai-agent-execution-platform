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

// ControlRepository holds what people do to a run. Requests to a worker do not change the version, so
// they never make the worker's next commit fail.
type ControlRepository struct {
	db    *database.Database
	clock clock.Clock
	ids   idgen.Generator
}

func NewControlRepository(db *database.Database, clk clock.Clock, ids idgen.Generator) *ControlRepository {
	return &ControlRepository{db: db, clock: clk, ids: ids}
}

func (r *ControlRepository) change(
	ctx context.Context, tenantID, userID string, id uuid.UUID, fn func(tx pgx.Tx, e *model.Execution, now time.Time) error,
) (*model.Execution, error) {
	var e *model.Execution
	err := r.db.WithTenant(ctx, tenantID, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT FROM executions WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, tenantID, id); err != nil {
			return fmt.Errorf("lock run: %w", err)
		}
		var err error
		if e, err = getExecution(ctx, tx, tenantID, userID, id); err != nil {
			return err
		}
		if err = fn(tx, e, r.clock.Now()); err != nil {
			return err
		}
		e, err = getExecution(ctx, tx, tenantID, userID, id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return e, nil
}

func (r *ControlRepository) Cancel(ctx context.Context, tenantID, userID string, id uuid.UUID) (*model.Execution, error) {
	return r.change(ctx, tenantID, userID, id, func(tx pgx.Tx, e *model.Execution, now time.Time) error {
		switch {
		case e.State == model.StateCancelled:
			return nil
		case e.State.Terminal():
			return ErrInvalidTransition
		case e.State.Held() || e.OpenOperation != nil: // a refund in flight is settled first
			_, err := tx.Exec(ctx, `UPDATE executions SET cancel_requested = true WHERE tenant_id = $1 AND id = $2`, tenantID, id)
			return err
		}
		return r.move(ctx, tx, e, model.StateCancelled, now)
	})
}

func (r *ControlRepository) Pause(ctx context.Context, tenantID string, id uuid.UUID) (*model.Execution, error) {
	return r.change(ctx, tenantID, "", id, func(tx pgx.Tx, e *model.Execution, _ time.Time) error {
		if e.State.Terminal() {
			return ErrInvalidTransition
		}
		if e.State == model.StatePaused {
			return nil
		}
		_, err := tx.Exec(ctx, `UPDATE executions SET pause_requested = true WHERE tenant_id = $1 AND id = $2`, tenantID, id)
		return err
	})
}

func (r *ControlRepository) Resume(ctx context.Context, tenantID string, id uuid.UUID) (*model.Execution, error) {
	return r.change(ctx, tenantID, "", id, func(tx pgx.Tx, e *model.Execution, now time.Time) error {
		if e.State == model.StatePaused {
			return r.move(ctx, tx, e, model.StateQueued, now)
		}
		if e.State.Terminal() || !e.PauseRequested {
			return ErrInvalidTransition
		}
		_, err := tx.Exec(ctx, `UPDATE executions SET pause_requested = false WHERE tenant_id = $1 AND id = $2`, tenantID, id)
		return err
	})
}

// move changes the state of a run that no worker holds. The caller has locked the row.
func (r *ControlRepository) move(ctx context.Context, tx pgx.Tx, e *model.Execution, to model.State, now time.Time) error {
	outboxID, err := r.ids.New()
	if err != nil {
		return fmt.Errorf("create outbox id: %w", err)
	}
	batch := &pgx.Batch{}
	if err = queueMove(batch, parkedRun{ID: e.ID, TenantID: e.TenantID, State: e.State, LastEventSeq: e.LastEventSeq}, to, "", outboxID, now); err != nil {
		return err
	}
	if err = tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("change state: %w", err)
	}
	return nil
}

type parkedRun struct {
	ID           uuid.UUID
	TenantID     string
	State        model.State
	LastEventSeq int64
}

// queueMove adds the statements that move a locked run which no worker holds. The events in first are
// stored before the event of the new state.
func queueMove(batch *pgx.Batch, e parkedRun, to model.State, errorCode string, outboxID uuid.UUID, now time.Time, first ...model.NewEvent) error {
	if !model.CanTransition(e.State, to) {
		return fmt.Errorf("%w: %s to %s", ErrInvalidTransition, e.State, to)
	}
	events := append(first, stateEvent(to, errorCode)) //nolint:gocritic // first is not used again
	batch.Queue(`
		UPDATE executions SET state = $3, version = version + 1, updated_at = $4, last_event_seq = $5, error_code = $6,
			finished_at = CASE WHEN $7 THEN $4::timestamptz END,
			queued_at = CASE WHEN $3 = 'QUEUED' THEN $4::timestamptz ELSE queued_at END,
			redispatch_at = CASE WHEN $3 = 'QUEUED' THEN $8::timestamptz ELSE redispatch_at END, redispatches = 0
		WHERE tenant_id = $1 AND id = $2`,
		e.TenantID, e.ID, string(to), now, e.LastEventSeq+int64(len(events)), errorCode, to.Terminal(), now.Add(redispatchAfter))
	if err := queueEvents(batch, &model.Execution{ID: e.ID, TenantID: e.TenantID}, events, e.LastEventSeq+1, now); err != nil {
		return err
	}
	if e.State == model.StateWaitingForApproval && to.Terminal() {
		// Nobody can approve an action of a run that has ended.
		batch.Queue(`UPDATE approvals SET state = 'EXPIRED' WHERE execution_id = $1 AND state = 'REQUESTED'`, e.ID)
	}
	if to == model.StateQueued {
		return queueDispatch(batch, e.TenantID, e.ID, outboxID, now)
	}
	return nil
}
