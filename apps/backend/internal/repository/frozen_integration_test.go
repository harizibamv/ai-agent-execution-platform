//go:build integration

package repository_test

import (
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

// A worker can freeze between two statements of a commit. PostgreSQL then still holds its row lock, and
// recovery skips locked rows.
func TestWorkerFrozenInsideATransactionDoesNotBlockRecovery(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	e := apptest.Submit(t, db)
	claim(t, db, e, "w1")
	db.ExpireLease(t, e.ID)

	cfg := *db.Config
	cfg.Database.User, cfg.Database.IdleTxTimeout = database.AppRole, 300*time.Millisecond
	log := zerolog.Nop()
	frozen, err := database.New(t.Context(), &cfg, &log)
	require.NoError(t, err)
	t.Cleanup(frozen.Close)
	tx, err := frozen.Pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(t.Context()) }) // the server has closed it already
	_, err = tx.Exec(t.Context(), "SELECT set_config('app.tenant_id', $1, true)", e.TenantID)
	require.NoError(t, err)
	tag, err := tx.Exec(t.Context(), "UPDATE executions SET updated_at = now() WHERE id = $1", e.ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected())

	recovery := repository.NewRecoveryRepository(db.System, clock.System{}, idgen.V7{})
	require.Eventually(t, func() bool {
		list, err := recovery.RecoverExpired(t.Context(), 10)
		return err == nil && len(list) == 1
	}, 5*time.Second, 50*time.Millisecond, "the frozen transaction still holds the run")
}
