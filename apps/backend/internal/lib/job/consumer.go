package job

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

// NewConsumer returns a function that passes dispatch messages to handle until its context is cancelled.
func NewConsumer(client redis.UniversalClient, concurrency int, drainTimeout time.Duration, log *zerolog.Logger,
) func(ctx context.Context, handle func(ctx context.Context, tenantID string, id uuid.UUID) error) error {
	return func(ctx context.Context, handle func(ctx context.Context, tenantID string, id uuid.UUID) error) error {
		server := asynq.NewServerFromRedisClient(client, asynq.Config{
			Concurrency:              concurrency,
			Queues:                   map[string]int{QueueDispatch: 1},
			TaskCheckInterval:        200 * time.Millisecond,
			DelayedTaskCheckInterval: time.Second,
			ShutdownTimeout:          drainTimeout,
			RetryDelayFunc:           func(n int, _ error, _ *asynq.Task) time.Duration { return time.Second << min(n, 5) },
			Logger:                   asynqLogger{log},
			ErrorHandler: asynq.ErrorHandlerFunc(func(_ context.Context, _ *asynq.Task, err error) {
				log.Error().Err(err).Msg("dispatch failed")
			}),
		})
		mux := asynq.NewServeMux()
		mux.HandleFunc(model.OutboxDispatch, func(taskCtx context.Context, task *asynq.Task) error {
			if ctx.Err() != nil {
				return ctx.Err() // shutting down: another worker takes the message
			}
			var p model.DispatchPayload
			if err := json.Unmarshal(task.Payload(), &p); err != nil {
				return fmt.Errorf("decode dispatch: %w: %w", err, asynq.SkipRetry)
			}
			return handle(taskCtx, p.TenantID, p.ExecutionID)
		})
		if err := server.Start(mux); err != nil {
			return fmt.Errorf("start queue consumer: %w", err)
		}
		<-ctx.Done()
		server.Stop()
		server.Shutdown() // waits for the running handlers
		return nil
	}
}

type asynqLogger struct{ log *zerolog.Logger }

func (l asynqLogger) Debug(args ...any) {
	l.log.Debug().Str("component", "asynq").Msg(fmt.Sprint(args...))
}
func (l asynqLogger) Info(args ...any) {
	l.log.Debug().Str("component", "asynq").Msg(fmt.Sprint(args...))
}
func (l asynqLogger) Warn(args ...any) {
	l.log.Warn().Str("component", "asynq").Msg(fmt.Sprint(args...))
}
func (l asynqLogger) Error(args ...any) {
	l.log.Error().Str("component", "asynq").Msg(fmt.Sprint(args...))
}
func (l asynqLogger) Fatal(args ...any) {
	l.log.Error().Str("component", "asynq").Msg(fmt.Sprint(args...))
}
