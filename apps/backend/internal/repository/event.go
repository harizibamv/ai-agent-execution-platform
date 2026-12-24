package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

// EventPage holds the events after a number. If State is terminal, they include everything up to the end.
type EventPage struct {
	Events []model.Event
	State  model.State
}

// maxClockSkew is how far the clocks of two processes may differ. Events get their time from their writer.
const maxClockSkew = time.Hour

// Events returns up to limit events after the given number. A non-empty userID limits the search to that
// user's runs. Numbers are given out under a lock on the run, so an event is never added before one that
// was already read.
func (r *ExecutionRepository) Events(ctx context.Context, tenantID, userID string, id uuid.UUID, after int64, limit int) (*EventPage, error) {
	p := &EventPage{}
	err := r.db.WithTenant(ctx, tenantID, func(tx pgx.Tx) error {
		var createdAt time.Time
		var lastSeq int64
		err := tx.QueryRow(ctx, `SELECT state, last_event_seq, created_at FROM executions
			WHERE tenant_id = $1 AND id = $2 AND ($3 = '' OR user_id = $3)`, tenantID, id, userID).Scan(&p.State, &lastSeq, &createdAt)
		if err != nil {
			return fmt.Errorf("find run: %w", err)
		}
		if lastSeq <= after {
			return nil
		}
		// The time limits the search to the partitions that can hold the run's events.
		rows, err := tx.Query(ctx, `SELECT seq, type, data, created_at FROM execution_events
			WHERE tenant_id = $1 AND execution_id = $2 AND seq > $3 AND created_at >= $4 ORDER BY seq LIMIT $5`,
			tenantID, id, after, createdAt.Add(-maxClockSkew), limit)
		if err != nil {
			return fmt.Errorf("read events: %w", err)
		}
		p.Events, err = pgx.CollectRows(rows, pgx.RowToStructByPos[model.Event])
		if err != nil {
			return fmt.Errorf("read events: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}
