//go:build integration

// Package testing provides real PostgreSQL and Redis servers for integration tests.
package testing

import (
	"context"
	"fmt"
	"net"
	"os"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
)

const (
	postgresImage = "postgres:16.11-alpine"
	redisImage    = "redis:7.4.8-alpine"
	password      = "test-password"
	template      = "app_template"
	megabyte      = 1 << 20

	TenantA = "tenant-a"
	TenantB = "tenant-b"
)

func limitMemory(bytes int64) testcontainers.CustomizeRequestOption {
	return testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) { hc.Memory = bytes })
}

// The runner in ./run sets these, so that every package shares one server of each kind. Without them, a
// test binary starts its own servers, which is convenient for a single package.
const (
	EnvPostgres = "TEST_POSTGRES_ADDR"
	EnvRedis    = "TEST_REDIS_ADDR"
)

// On Windows, Testcontainers mounts the named pipe into its clean-up container, which some Docker
// Desktop versions cannot use. The Linux socket path works, because the engine itself runs on Linux.
var fixWindowsSocket = sync.OnceValue(func() error {
	const override = "TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE"
	if runtime.GOOS != "windows" || os.Getenv(override) != "" {
		return nil
	}
	return os.Setenv(override, "/var/run/docker.sock")
})

// StartPostgres starts a server and creates the migrated template database.
func StartPostgres(ctx context.Context) (address string, stop func(), err error) {
	if err = fixWindowsSocket(); err != nil {
		return "", func() {}, err
	}
	c, err := testcontainers.Run(ctx, postgresImage,
		testcontainers.WithEnv(map[string]string{"POSTGRES_PASSWORD": password}),
		testcontainers.WithExposedPorts("5432/tcp"),
		// Durability is off for speed. Tests that restart PostgreSQL start their own server.
		// The data is in memory, so that test runs do not fill the disk of the Docker VM.
		testcontainers.WithCmd("postgres", "-c", "fsync=off", "-c", "max_connections=300", "-c", "max_wal_size=128MB"),
		testcontainers.WithTmpfs(map[string]string{"/var/lib/postgresql/data": "size=768m"}),
		limitMemory(1024*megabyte),
		testcontainers.WithWaitStrategyAndDeadline(time.Minute,
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
			wait.ForListeningPort("5432/tcp")),
	)
	stop = func() { _ = testcontainers.TerminateContainer(c) }
	if err != nil {
		return "", stop, fmt.Errorf("start postgres: %w", err)
	}
	address, err = c.PortEndpoint(ctx, "5432/tcp", "")
	if err != nil {
		return "", stop, err
	}
	cfg, err := baseConfig(address)
	if err != nil {
		return "", stop, err
	}
	if err = adminExec(ctx, cfg, "CREATE DATABASE "+template); err != nil {
		return "", stop, err
	}
	log := zerolog.Nop()
	cfg.Database.Name = template
	if err = database.Migrate(ctx, &log, cfg); err != nil {
		return "", stop, err
	}
	return address, stop, database.SeedDevelopment(ctx, cfg, TenantA, TenantB)
}

// StartRedis starts a server with enough databases to give every test its own.
func StartRedis(ctx context.Context) (address string, stop func(), err error) {
	if err = fixWindowsSocket(); err != nil {
		return "", func() {}, err
	}
	c, err := testcontainers.Run(ctx, redisImage,
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithCmd("redis-server", "--databases", "10000", "--save", ""),
		limitMemory(256*megabyte),
		testcontainers.WithWaitStrategyAndDeadline(time.Minute, wait.ForListeningPort("6379/tcp")),
	)
	stop = func() { _ = testcontainers.TerminateContainer(c) }
	if err != nil {
		return "", stop, fmt.Errorf("start redis: %w", err)
	}
	address, err = c.PortEndpoint(ctx, "6379/tcp", "")
	return address, stop, err
}

func shared(env string, start func(context.Context) (string, func(), error)) func() (string, error) {
	return sync.OnceValues(func() (string, error) {
		if address := os.Getenv(env); address != "" {
			return address, nil
		}
		address, _, err := start(context.Background()) // Testcontainers' reaper stops it later
		return address, err
	})
}

var (
	postgresAddress = shared(EnvPostgres, StartPostgres)
	redisAddress    = shared(EnvRedis, StartRedis)
)

func baseConfig(address string) (*config.Config, error) {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		return nil, err
	}
	return &config.Config{
		Primary: config.Primary{Env: "test"},
		Server: config.ServerConfig{
			RequestTimeout: 10 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second,
			IdleTimeout: 10 * time.Second, ShutdownTimeout: 5 * time.Second, MaxBodyBytes: 16 << 10,
		},
		Database: config.DatabaseConfig{
			Host: host, Port: port, User: "postgres", Password: password, Name: "postgres", SSLMode: "disable",
			MaxOpenConns: 10, ConnMaxLifetime: time.Hour, ConnMaxIdleTime: time.Minute, ConnectTimeout: 10 * time.Second, IdleTxTimeout: 10 * time.Second,
			AppPassword: password, SystemPassword: password,
		},
		Auth:      config.AuthConfig{Provider: "local", LocalSecret: "0123456789abcdef0123456789abcdef"},
		RateLimit: config.RateLimitConfig{UserPerSecond: 10_000, UserBurst: 10_000, TenantPerSecond: 10_000, TenantBurst: 10_000},
		Scheduler: config.SchedulerConfig{OutboxPollInterval: 10 * time.Millisecond, OutboxBatchSize: 100, EventRetention: 30 * 24 * time.Hour,
			RecoveryInterval: 100 * time.Millisecond, MaxRunAge: 48 * time.Hour, CheckpointRetention: 7 * 24 * time.Hour},
	}, nil
}

func adminExec(ctx context.Context, cfg *config.Config, statement string) error {
	conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://%s:%s@%s:%d/postgres?sslmode=disable",
		cfg.Database.User, password, cfg.Database.Host, cfg.Database.Port))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	_, err = conn.Exec(ctx, statement)
	return err
}

// DB is a migrated database used by one test only, opened with each of the three roles.
type DB struct {
	Config *config.Config // the owner's settings
	Owner  *database.Database
	App    *database.Database
	System *database.Database
}

func NewDB(t *testing.T) *DB {
	t.Helper()
	address, err := postgresAddress()
	require.NoError(t, err)
	admin, err := baseConfig(address)
	require.NoError(t, err)
	cfg := *admin
	cfg.Database.Name = "test_" + uuid.NewString()[:8]
	require.NoError(t, adminExec(t.Context(), admin, "CREATE DATABASE "+cfg.Database.Name+" TEMPLATE "+template))
	t.Cleanup(func() {
		require.NoError(t, adminExec(context.Background(), admin, "DROP DATABASE "+cfg.Database.Name+" WITH (FORCE)"))
	})

	open := func(user string) *database.Database {
		c := cfg
		c.Database.User = user
		log := zerolog.Nop()
		db, err := database.New(t.Context(), &c, &log)
		require.NoError(t, err)
		t.Cleanup(db.Close)
		return db
	}
	return &DB{Config: &cfg, Owner: open("postgres"), App: open(database.AppRole), System: open(database.SystemRole)}
}

// NewRedis returns a client for a Redis database that no other test uses.
func NewRedis(t *testing.T) *redis.Client {
	t.Helper()
	address, err := redisAddress()
	require.NoError(t, err)
	counter := redis.NewClient(&redis.Options{Addr: address})
	defer func() { _ = counter.Close() }()
	number, err := counter.Incr(t.Context(), "next_database").Result()
	require.NoError(t, err)
	client := redis.NewClient(&redis.Options{Addr: address, DB: int(number)})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// DeadRedis returns a client whose server does not exist.
func DeadRedis(t *testing.T) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	t.Cleanup(func() { _ = client.Close() })
	return client
}
