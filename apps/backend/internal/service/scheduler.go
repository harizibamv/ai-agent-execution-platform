package service

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
)

type OutboxPublisher interface {
	Publish(ctx context.Context, m model.OutboxMessage) error
}

// Scheduler runs background jobs. Several instances can run at once.
type Scheduler struct {
	cfg         config.SchedulerConfig
	outbox      *repository.OutboxRepository
	maintenance *repository.MaintenanceRepository
	recovery    *repository.RecoveryRepository
	publisher   OutboxPublisher
	clock       clock.Clock
	metrics     *telemetry.Metrics
	log         *zerolog.Logger
}

func NewScheduler(
	cfg config.SchedulerConfig, outbox *repository.OutboxRepository, maintenance *repository.MaintenanceRepository,
	recovery *repository.RecoveryRepository, publisher OutboxPublisher, clk clock.Clock, metrics *telemetry.Metrics, log *zerolog.Logger,
) *Scheduler {
	return &Scheduler{cfg: cfg, outbox: outbox, maintenance: maintenance, recovery: recovery, publisher: publisher, clock: clk, metrics: metrics, log: log}
}

const (
	maxBackoff          = 5 * time.Second
	jobTimeout          = 30 * time.Second
	outboxAgeInterval   = 5 * time.Second
	maintenanceInterval = time.Hour
	expiredKeysPerRun   = 10_000
	recoveryBatch       = 200
)

// Run blocks until ctx is cancelled and the current jobs have finished.
func (s *Scheduler) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return s.loop(ctx, "outbox", s.cfg.OutboxPollInterval, s.RelayOnce) })
	g.Go(func() error { return s.loop(ctx, "outbox_age", outboxAgeInterval, s.measureOutbox) })
	g.Go(func() error { return s.loop(ctx, "recovery", s.cfg.RecoveryInterval, s.recoverExpired) })
	g.Go(func() error { return s.loop(ctx, "redispatch", s.cfg.RecoveryInterval, s.redispatch) })
	g.Go(func() error { return s.loop(ctx, "stop_parked", s.cfg.RecoveryInterval, s.stopParked) })
	g.Go(func() error { return s.loop(ctx, "maintenance", maintenanceInterval, s.maintain) })
	return g.Wait()
}

// loop runs job again at once while it reports more work, otherwise after the interval. Failures back off.
// A job that has started is allowed to finish after ctx is cancelled, within its own timeout.
func (s *Scheduler) loop(ctx context.Context, name string, interval time.Duration, job func(context.Context) (more bool, err error)) error {
	failures := 0
	for ctx.Err() == nil {
		jobCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), jobTimeout)
		more, err := job(jobCtx)
		cancel()

		wait := interval
		switch {
		case err != nil:
			failures++
			wait = backoff(interval, failures)
			s.log.Error().Err(err).Str("job", name).Int("failures", failures).Dur("retry_in", wait).Msg("scheduler job failed")
		default:
			failures = 0
			s.metrics.SchedulerLastRun.WithLabelValues(name).SetToCurrentTime()
			if more {
				continue
			}
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return nil
}

func backoff(base time.Duration, failures int) time.Duration {
	limit := max(base, maxBackoff)
	d := min(limit, base<<min(failures, 10))
	return d/2 + rand.N(d/2+1) //nolint:gosec // jitter needs no cryptographic randomness
}

// RelayOnce publishes one batch and reports whether more messages are probably waiting.
func (s *Scheduler) RelayOnce(ctx context.Context) (bool, error) {
	published, err := s.outbox.Relay(ctx, s.clock.Now(), s.cfg.OutboxBatchSize, func(ctx context.Context, m model.OutboxMessage) error {
		if err := s.publisher.Publish(ctx, m); err != nil {
			return err
		}
		s.metrics.OutboxPublished.WithLabelValues(m.Kind).Inc()
		return nil
	})
	if err != nil {
		s.metrics.OutboxErrors.Inc()
		return false, err
	}
	return published == s.cfg.OutboxBatchSize, nil
}

func (s *Scheduler) measureOutbox(ctx context.Context) (bool, error) {
	age, err := s.outbox.OldestAge(ctx, s.clock.Now())
	if err != nil {
		return false, err
	}
	s.metrics.OutboxOldestAge.Set(age.Seconds())
	return false, nil
}

func (s *Scheduler) maintain(ctx context.Context) (bool, error) {
	if err := s.maintenance.MaintainPartitions(ctx, s.cfg.EventRetention, s.cfg.CheckpointRetention); err != nil {
		return false, err
	}
	deleted, err := s.maintenance.DeleteExpiredKeys(ctx, s.clock.Now(), expiredKeysPerRun)
	return deleted == expiredKeysPerRun, err
}

// recoverExpired takes runs away from workers that stopped renewing their leases.
func (s *Scheduler) recoverExpired(ctx context.Context) (bool, error) {
	recovered, err := s.recovery.RecoverExpired(ctx, recoveryBatch)
	for _, r := range recovered {
		s.metrics.Recoveries.WithLabelValues(string(r.State)).Inc()
		s.log.Warn().Str("tenant_id", r.TenantID).Stringer("execution_id", r.ExecutionID).
			Str("state", string(r.State)).Int("recoveries", r.Recoveries).Msg("run recovered from a silent worker")
	}
	return len(recovered) == recoveryBatch, err
}

func (s *Scheduler) redispatch(ctx context.Context) (bool, error) {
	n, err := s.recovery.Redispatch(ctx, recoveryBatch)
	s.metrics.Redispatched.Add(float64(n))
	return n == recoveryBatch, err
}

func (s *Scheduler) stopParked(ctx context.Context) (bool, error) {
	n, err := s.recovery.StopParked(ctx, s.clock.Now().Add(-s.cfg.MaxRunAge), recoveryBatch)
	return n == recoveryBatch, err
}
