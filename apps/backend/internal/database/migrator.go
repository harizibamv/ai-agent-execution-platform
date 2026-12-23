package database

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/tern/v2/migrate"
	"github.com/rs/zerolog"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
)

const (
	AppRole    = "agentplatform_app"
	SystemRole = "agentplatform_system"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrate applies pending migrations as the owner. It is a separate step and never runs on start-up.
func Migrate(ctx context.Context, log *zerolog.Logger, cfg *config.Config) (err error) {
	conn, err := pgx.Connect(ctx, dsn(&cfg.Database))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { err = errors.Join(err, conn.Close(context.WithoutCancel(ctx))) }()

	m, err := migrate.NewMigrator(ctx, conn, "schema_version")
	if err != nil {
		return fmt.Errorf("create migrator: %w", err)
	}
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return fmt.Errorf("open migrations: %w", err)
	}
	if err = m.LoadMigrations(files); err != nil {
		return fmt.Errorf("load migrations: %w", err)
	}
	from, err := m.GetCurrentVersion(ctx)
	if err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}
	if err = m.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	log.Info().Int32("from", from).Int("to", len(m.Migrations)).Msg("database schema is up to date")

	for role, password := range map[string]string{AppRole: cfg.Database.AppPassword, SystemRole: cfg.Database.SystemPassword} {
		if err = setRolePassword(ctx, conn, role, password); err != nil {
			return err
		}
	}
	return nil
}

func setRolePassword(ctx context.Context, conn *pgx.Conn, role, password string) error {
	if password == "" {
		return nil
	}
	// ALTER ROLE takes no parameters, so PostgreSQL itself does the quoting.
	var statement string
	if err := conn.QueryRow(ctx, "SELECT format('ALTER ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)", role, password).
		Scan(&statement); err != nil {
		return fmt.Errorf("prepare role %s: %w", role, err)
	}
	if _, err := conn.Exec(ctx, statement); err != nil {
		return fmt.Errorf("set password of role %s: %w", role, err)
	}
	return nil
}

// SeedDevelopment creates demo tenants. It refuses to run in production.
func SeedDevelopment(ctx context.Context, cfg *config.Config, tenants ...string) (err error) {
	if cfg.IsProduction() {
		return errors.New("development data cannot be created in production")
	}
	conn, err := pgx.Connect(ctx, dsn(&cfg.Database))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { err = errors.Join(err, conn.Close(context.WithoutCancel(ctx))) }()
	for _, id := range tenants {
		if _, err = conn.Exec(ctx, "INSERT INTO tenants (id, name) VALUES ($1, $1) ON CONFLICT (id) DO NOTHING", id); err != nil {
			return fmt.Errorf("create tenant %s: %w", id, err)
		}
	}
	return nil
}
