package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
)

// Server holds what every mode shares.
type Server struct {
	Config  *config.Config
	Logger  *zerolog.Logger
	DB      *database.Database
	Redis   *redis.Client
	Metrics *telemetry.Metrics
}

func New(ctx context.Context, cfg *config.Config, log *zerolog.Logger) (*Server, error) {
	db, err := database.New(ctx, cfg, log)
	if err != nil {
		return nil, err
	}
	metrics := telemetry.NewMetrics()
	metrics.WatchPool(db.Pool)
	return &Server{
		Config: cfg, Logger: log, DB: db, Metrics: metrics,
		// The client connects when it is first used, so the process starts even if Redis is down.
		Redis: redis.NewClient(&redis.Options{
			Addr: cfg.Redis.Address, Password: cfg.Redis.Password,
			DialTimeout: 2 * time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second,
		}),
	}, nil
}

// Close releases the stores. Call it only after all work has stopped; Run guarantees that order.
func (s *Server) Close() error {
	err := s.Redis.Close()
	s.DB.Close()
	return err
}

// Component does work until its context is cancelled, then drains and returns.
type Component func(ctx context.Context) error

var ErrDrainTimeout = errors.New("components did not stop in time")

// Run runs the components until ctx is cancelled or one of them fails. It returns only after all of
// them have drained or the timeout has passed, so the caller can then close the stores safely.
func Run(ctx context.Context, drainTimeout time.Duration, components ...Component) error {
	g, ctx := errgroup.WithContext(ctx)
	for _, component := range components {
		g.Go(func() error { return component(ctx) })
	}
	done := make(chan error, 1)
	go func() { done <- g.Wait() }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	timer := time.NewTimer(drainTimeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return ErrDrainTimeout
	}
}

type stoppingKey struct{}

// Stopping returns a channel that is closed when the server begins to shut down. Requests that would
// otherwise stay open must end then. For other contexts it returns nil, which blocks forever.
func Stopping(ctx context.Context) <-chan struct{} {
	c, _ := ctx.Value(stoppingKey{}).(<-chan struct{})
	return c
}

// HTTP serves handler on port. On shutdown it stops accepting connections and finishes open requests.
func HTTP(cfg *config.ServerConfig, port int, handler http.Handler) Component {
	return func(ctx context.Context) error {
		srv := &http.Server{
			Addr: fmt.Sprintf(":%d", port), Handler: handler,
			ReadHeaderTimeout: cfg.ReadTimeout, ReadTimeout: cfg.ReadTimeout,
			WriteTimeout: cfg.WriteTimeout, IdleTimeout: cfg.IdleTimeout,
			BaseContext: func(net.Listener) context.Context {
				return context.WithValue(context.WithoutCancel(ctx), stoppingKey{}, ctx.Done())
			},
		}
		failed := make(chan error, 1)
		go func() { failed <- srv.ListenAndServe() }()
		select {
		case err := <-failed:
			return fmt.Errorf("serve on port %d: %w", port, err)
		case <-ctx.Done():
		}
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shut down port %d: %w", port, err)
		}
		return nil
	}
}
