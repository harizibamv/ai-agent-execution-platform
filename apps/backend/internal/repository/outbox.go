package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

// OutboxRepository needs the system role, because it works across tenants.
type OutboxRepository struct {
	db *database.Database
}

func NewOutboxRepository(db *database.Database) *OutboxRepository { return &OutboxRepository{db: db} }

// Relay publishes up to limit messages and deletes those that were published. If publish fails, the
// messages already published are still deleted and the rest stay for the next attempt. A crash before
// the commit publishes some messages again, so consumers must be idempotent.
// SKIP LOCKED lets several schedulers work at once.
func (r *OutboxRepository) Relay(
	ctx context.Context, now time.Time, limit int, publish func(context.Context, model.OutboxMessage) error,
) (published int, err error) {
	var publishErr error
	err = pgx.BeginFunc(ctx, r.db.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, tenant_id, kind, payload FROM outbox
			WHERE available_at <= $1 ORDER BY available_at, id LIMIT $2 FOR UPDATE SKIP LOCKED`, now, limit)
		if err != nil {
			return fmt.Errorf("read outbox: %w", err)
		}
		messages, err := pgx.CollectRows(rows, pgx.RowToStructByPos[model.OutboxMessage])
		if err != nil {
			return fmt.Errorf("read outbox: %w", err)
		}
		done := make([]uuid.UUID, 0, len(messages))
		for _, m := range messages {
			if publishErr = publish(ctx, m); publishErr != nil {
				break
			}
			done = append(done, m.ID)
		}
		published = len(done)
		if published == 0 {
			return nil
		}
		if _, err = tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, done); err != nil {
			return fmt.Errorf("delete published messages: %w", err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if publishErr != nil {
		return published, fmt.Errorf("publish: %w", publishErr)
	}
	return published, nil
}

// OldestAge is how long the oldest unpublished message has been ready.
func (r *OutboxRepository) OldestAge(ctx context.Context, now time.Time) (time.Duration, error) {
	var oldest *time.Time
	if err := r.db.Pool.QueryRow(ctx, `SELECT min(available_at) FROM outbox`).Scan(&oldest); err != nil {
		return 0, fmt.Errorf("oldest outbox message: %w", err)
	}
	if oldest == nil {
		return 0, nil
	}
	return max(0, now.Sub(*oldest)), nil
}
