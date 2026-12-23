// Package job sends work to Asynq. A task is only a wake-up signal; PostgreSQL holds the truth.
package job

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

const (
	QueueDispatch  = "dispatch"
	publishTimeout = 2 * time.Second
	maxRetry       = 5
)

type Publisher struct {
	client *asynq.Client
}

func NewPublisher(client redis.UniversalClient) *Publisher {
	return &Publisher{client: asynq.NewClientFromRedisClient(client)}
}

// Publish uses the outbox row ID as the task ID, so relaying a row twice adds one task. It must not be
// the execution ID: a dead worker's task keeps its ID reserved, which would block the recovery message.
func (p *Publisher) Publish(ctx context.Context, m model.OutboxMessage) error {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	_, err := p.client.EnqueueContext(ctx, asynq.NewTask(m.Kind, m.Payload),
		asynq.TaskID(m.ID.String()), asynq.Queue(QueueDispatch), asynq.MaxRetry(maxRetry))
	if err != nil && !errors.Is(err, asynq.ErrTaskIDConflict) {
		return fmt.Errorf("enqueue %s: %w", m.Kind, err)
	}
	return nil
}
