//go:build integration

package repository_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/job"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

func addMessages(t *testing.T, db *apptest.DB, n int, at time.Time) {
	t.Helper()
	for range n {
		_, err := db.Owner.Pool.Exec(t.Context(),
			`INSERT INTO outbox VALUES ($1, $2, $3, '{}', $4)`, uuid.New(), apptest.TenantA, model.OutboxDispatch, at)
		require.NoError(t, err)
	}
}

func remaining(t *testing.T, db *apptest.DB) (n int) {
	t.Helper()
	require.NoError(t, db.Owner.Pool.QueryRow(t.Context(), "SELECT count(*) FROM outbox").Scan(&n))
	return n
}

func TestRelayKeepsWhatItCouldNotPublish(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	now := time.Now()
	addMessages(t, db, 5, now)
	addMessages(t, db, 1, now.Add(time.Hour)) // not ready yet
	outbox := repository.NewOutboxRepository(db.System)

	calls, down := 0, errors.New("redis is down")
	n, err := outbox.Relay(t.Context(), now, 10, func(context.Context, model.OutboxMessage) error {
		if calls++; calls == 3 {
			return down
		}
		return nil
	})
	require.ErrorIs(t, err, down)
	assert.Equal(t, 2, n)
	assert.Equal(t, 4, remaining(t, db))

	n, err = outbox.Relay(t.Context(), now, 10, func(context.Context, model.OutboxMessage) error { return nil })
	require.NoError(t, err)
	assert.Equal(t, 3, n)
	assert.Equal(t, 1, remaining(t, db), "the future message stays")
}

func TestConcurrentRelaysPublishEachMessageOnce(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	now := time.Now()
	addMessages(t, db, 200, now)
	outbox := repository.NewOutboxRepository(db.System)
	var mu sync.Mutex
	seen := map[uuid.UUID]int{}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				n, err := outbox.Relay(t.Context(), now, 10, func(_ context.Context, m model.OutboxMessage) error {
					mu.Lock()
					defer mu.Unlock()
					seen[m.ID]++
					return nil
				})
				if !assert.NoError(t, err) || n == 0 {
					return
				}
			}
		})
	}
	wg.Wait()
	assert.Len(t, seen, 200)
	for id, n := range seen {
		assert.Equal(t, 1, n, id)
	}
	assert.Equal(t, 0, remaining(t, db))
}

func TestPublishingTheSameRowTwiceAddsOneTask(t *testing.T) {
	t.Parallel()
	client := apptest.NewRedis(t)
	publisher := job.NewPublisher(client)
	m := model.OutboxMessage{ID: uuid.New(), Kind: model.OutboxDispatch, Payload: []byte("{}")}
	require.NoError(t, publisher.Publish(t.Context(), m))
	require.NoError(t, publisher.Publish(t.Context(), m))
	info, err := asynq.NewInspectorFromRedisClient(client).GetQueueInfo(job.QueueDispatch)
	require.NoError(t, err)
	assert.Equal(t, 1, info.Pending)
}

func TestMaintenance(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	ctx := t.Context()
	maintenance := repository.NewMaintenanceRepository(db.System)
	exists := func(day time.Time) (ok bool) {
		require.NoError(t, db.Owner.Pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL",
			"execution_events_"+day.UTC().Format("20060102")).Scan(&ok))
		return ok
	}
	old := time.Now().UTC().AddDate(0, 0, -40)
	_, err := db.Owner.Pool.Exec(ctx, "CREATE TABLE execution_events_"+old.Format("20060102")+
		" PARTITION OF execution_events FOR VALUES FROM ('"+old.Format(time.DateOnly)+" 00:00+00') TO ('"+
		old.AddDate(0, 0, 1).Format(time.DateOnly)+" 00:00+00')")
	require.NoError(t, err)

	require.NoError(t, maintenance.MaintainPartitions(ctx, 30*24*time.Hour, 7*24*time.Hour))
	assert.False(t, exists(old), "expired partition is dropped")
	assert.True(t, exists(time.Now()))
	assert.True(t, exists(time.Now().AddDate(0, 0, 7)))

	_, err = db.Owner.Pool.Exec(ctx, `INSERT INTO idempotency_keys VALUES
		('tenant-a', 'u', 'old', '\x00', $1, now() - interval '1 hour'), ('tenant-a', 'u', 'new', '\x00', $1, now() + interval '1 hour')`, uuid.New())
	require.NoError(t, err)
	n, err := maintenance.DeleteExpiredKeys(ctx, time.Now(), 100)
	require.NoError(t, err)
	assert.EqualValues(t, 1, n)
}

func TestMigrateTwiceIsHarmless(t *testing.T) {
	t.Parallel()
	db := apptest.NewDB(t)
	log := zerolog.Nop()
	require.NoError(t, database.Migrate(t.Context(), &log, db.Config))
}
