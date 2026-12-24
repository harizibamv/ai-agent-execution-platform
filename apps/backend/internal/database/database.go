package database

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
)

type Database struct {
	Pool *pgxpool.Pool
}

// dsn builds a connection URL. url.UserPassword escapes both parts correctly.
func dsn(cfg *config.DatabaseConfig) string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(cfg.User, cfg.Password),
		Host:     net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:     cfg.Name,
		RawQuery: url.Values{"sslmode": {cfg.SSLMode}, "application_name": {config.ServiceName}}.Encode(),
	}
	return u.String()
}

func poolConfig(cfg *config.Config, log *zerolog.Logger) (*pgxpool.Config, error) {
	pc, err := pgxpool.ParseConfig(dsn(&cfg.Database))
	if err != nil {
		return nil, fmt.Errorf("parse database settings: %w", err)
	}
	pc.MaxConns = cfg.Database.MaxOpenConns
	pc.MinIdleConns = cfg.Database.MinIdleConns
	pc.MaxConnLifetime = cfg.Database.ConnMaxLifetime
	pc.MaxConnLifetimeJitter = cfg.Database.ConnMaxLifetime / 10
	pc.MaxConnIdleTime = cfg.Database.ConnMaxIdleTime
	pc.ConnConfig.ConnectTimeout = cfg.Database.ConnectTimeout
	pc.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = strconv.FormatInt(cfg.Database.IdleTxTimeout.Milliseconds(), 10)
	if threshold := cfg.Observability.Logging.SlowQueryThreshold; threshold > 0 {
		pc.ConnConfig.Tracer = &slowQueryTracer{log: log, threshold: threshold}
	}
	return pc, nil
}

// New opens the pool and checks that the database answers.
func New(ctx context.Context, cfg *config.Config, log *zerolog.Logger) (*Database, error) {
	pc, err := poolConfig(cfg, log)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("create database pool: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, cfg.Database.ConnectTimeout)
	defer cancel()
	if err = pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return &Database{Pool: pool}, nil
}

func (db *Database) Close() { db.Pool.Close() }

// WithTenant runs fn in a transaction that row-level security limits to one tenant.
func (db *Database) WithTenant(ctx context.Context, tenantID string, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, db.Pool, func(tx pgx.Tx) error {
		// The third argument makes the setting end with the transaction, so it is safe with pooling.
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant_id', $1, true)", tenantID); err != nil {
			return fmt.Errorf("set tenant: %w", err)
		}
		return fn(tx)
	})
}
