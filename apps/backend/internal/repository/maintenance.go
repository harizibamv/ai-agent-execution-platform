package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
)

const partitionDaysAhead = 7

// MaintenanceRepository applies retention rules. It needs the system role.
type MaintenanceRepository struct {
	db *database.Database
}

func NewMaintenanceRepository(db *database.Database) *MaintenanceRepository {
	return &MaintenanceRepository{db: db}
}

// MaintainPartitions creates the coming days' partitions and drops the expired ones.
func (r *MaintenanceRepository) MaintainPartitions(ctx context.Context, events, checkpoints time.Duration) error {
	for table, retention := range map[string]time.Duration{"execution_events": events, "checkpoints": checkpoints} {
		_, err := r.db.Pool.Exec(ctx, `SELECT maintain_partitions($1, $2, $3)`,
			table, partitionDaysAhead, int(retention/(24*time.Hour)))
		if err != nil {
			return fmt.Errorf("maintain partitions of %s: %w", table, err)
		}
	}
	return nil
}

// DeleteExpiredKeys removes a bounded number of expired idempotency keys.
func (r *MaintenanceRepository) DeleteExpiredKeys(ctx context.Context, now time.Time, limit int) (int64, error) {
	tag, err := r.db.Pool.Exec(ctx, `
		DELETE FROM idempotency_keys WHERE ctid = ANY(ARRAY(
			SELECT ctid FROM idempotency_keys WHERE expires_at <= $1 LIMIT $2))`, now, limit)
	if err != nil {
		return 0, fmt.Errorf("delete expired idempotency keys: %w", err)
	}
	return tag.RowsAffected(), nil
}
