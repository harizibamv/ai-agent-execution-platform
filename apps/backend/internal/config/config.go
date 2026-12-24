package config

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/knadh/koanf/providers/env/v2"
	"github.com/knadh/koanf/v2"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/policy"
)

// EnvPrefix starts every setting. "__" separates levels: AGENTPLATFORM_DATABASE__HOST is database.host.
const EnvPrefix = "AGENTPLATFORM_"

const EnvProduction = "production"

type Config struct {
	Primary       Primary             `koanf:"primary"`
	Server        ServerConfig        `koanf:"server"`
	Database      DatabaseConfig      `koanf:"database"`
	Redis         RedisConfig         `koanf:"redis"`
	Auth          AuthConfig          `koanf:"auth"`
	RateLimit     RateLimitConfig     `koanf:"rate_limit"`
	Scheduler     SchedulerConfig     `koanf:"scheduler"`
	Worker        WorkerConfig        `koanf:"worker"`
	LLM           LLMConfig           `koanf:"llm"`
	Services      ServicesConfig      `koanf:"services"`
	Fakes         FakesConfig         `koanf:"fakes"`
	Refunds       policy.RefundRules  `koanf:"refunds"`
	Approvals     ApprovalConfig      `koanf:"approvals"`
	Observability ObservabilityConfig `koanf:"observability"`
}

type Primary struct {
	Env string `koanf:"env" validate:"required,oneof=local test staging production"`
}

type ServerConfig struct {
	Port               int           `koanf:"port" validate:"min=1,max=65535"`
	InternalPort       int           `koanf:"internal_port" validate:"min=1,max=65535,nefield=Port"`
	ReadTimeout        time.Duration `koanf:"read_timeout" validate:"min=1s"`
	WriteTimeout       time.Duration `koanf:"write_timeout" validate:"min=1s"`
	IdleTimeout        time.Duration `koanf:"idle_timeout" validate:"min=1s"`
	RequestTimeout     time.Duration `koanf:"request_timeout" validate:"min=100ms"`
	ShutdownTimeout    time.Duration `koanf:"shutdown_timeout" validate:"min=1s"`
	MaxBodyBytes       int64         `koanf:"max_body_bytes" validate:"min=1024"`
	CORSAllowedOrigins []string      `koanf:"cors_allowed_origins"`
	Stream             StreamConfig  `koanf:"stream"`
}

// StreamConfig is about event streams, which the write and request timeouts do not apply to.
type StreamConfig struct {
	MaxOpen      int           `koanf:"max_open" validate:"min=1"` // per process
	PollInterval time.Duration `koanf:"poll_interval" validate:"min=10ms"`
	Heartbeat    time.Duration `koanf:"heartbeat" validate:"min=10ms"`
	WriteTimeout time.Duration `koanf:"write_timeout" validate:"min=10ms"`
	// MaxDuration bounds how long a stream can outlive its token.
	MaxDuration time.Duration `koanf:"max_duration" validate:"min=1s"`
}

type DatabaseConfig struct {
	Host            string        `koanf:"host" validate:"required"`
	Port            int           `koanf:"port" validate:"min=1,max=65535"`
	User            string        `koanf:"user" validate:"required"`
	Password        string        `koanf:"password"`
	Name            string        `koanf:"name" validate:"required"`
	SSLMode         string        `koanf:"ssl_mode" validate:"oneof=disable allow prefer require verify-ca verify-full"`
	MaxOpenConns    int32         `koanf:"max_open_conns" validate:"min=1"`
	MinIdleConns    int32         `koanf:"min_idle_conns" validate:"min=0,ltefield=MaxOpenConns"`
	ConnMaxLifetime time.Duration `koanf:"conn_max_lifetime" validate:"min=1s"`
	ConnMaxIdleTime time.Duration `koanf:"conn_max_idle_time" validate:"min=1s"`
	ConnectTimeout  time.Duration `koanf:"connect_timeout" validate:"min=1s"`
	// IdleTxTimeout ends the transaction of a process that froze or vanished. Its locks would otherwise keep
	// other workers from recovering the run, so it must be shorter than a lease.
	IdleTxTimeout time.Duration `koanf:"idle_tx_timeout" validate:"min=100ms"`

	// Only the migrate mode uses these: it sets the login passwords of the two restricted roles.
	AppPassword    string `koanf:"app_password"`
	SystemPassword string `koanf:"system_password"`
}

type RedisConfig struct {
	Address  string `koanf:"address" validate:"required"`
	Password string `koanf:"password"`
}

type AuthConfig struct {
	Provider       string `koanf:"provider" validate:"oneof=clerk local"`
	ClerkSecretKey string `koanf:"clerk_secret_key" validate:"required_if=Provider clerk"`
	// LocalSecret signs development tokens. The local provider refuses to start in production.
	LocalSecret string `koanf:"local_secret" validate:"required_if=Provider local,omitempty,min=32"`
}

type RateLimitConfig struct {
	UserPerSecond   int `koanf:"user_per_second" validate:"min=1"`
	UserBurst       int `koanf:"user_burst" validate:"min=1"`
	TenantPerSecond int `koanf:"tenant_per_second" validate:"min=1"`
	TenantBurst     int `koanf:"tenant_burst" validate:"min=1"`
}

type SchedulerConfig struct {
	OutboxPollInterval time.Duration `koanf:"outbox_poll_interval" validate:"min=10ms"`
	OutboxBatchSize    int           `koanf:"outbox_batch_size" validate:"min=1,max=1000"`
	EventRetention     time.Duration `koanf:"event_retention" validate:"min=24h"`
	RecoveryInterval   time.Duration `koanf:"recovery_interval" validate:"min=10ms"`
	MaxRunAge          time.Duration `koanf:"max_run_age" validate:"min=1m"`
	// A waiting run resumes from its checkpoint, so checkpoints must outlive the oldest run.
	CheckpointRetention time.Duration `koanf:"checkpoint_retention" validate:"min=24h,gtfield=MaxRunAge"`
}

type WorkerConfig struct {
	Concurrency   int           `koanf:"concurrency" validate:"min=1,max=2000"`
	LeaseTTL      time.Duration `koanf:"lease_ttl" validate:"min=3s"`
	RenewInterval time.Duration `koanf:"renew_interval" validate:"min=100ms"`
}

// LLMConfig uses the fake model unless the real one is chosen explicitly, because the real one costs money.
type LLMConfig struct {
	Provider string        `koanf:"provider" validate:"oneof=fake anthropic"`
	Model    string        `koanf:"model" validate:"required"`
	Timeout  time.Duration `koanf:"timeout" validate:"min=1s"`
	// APIKey comes from ANTHROPIC_API_KEY.
	APIKey      string        `koanf:"-" validate:"required_if=Provider anthropic"`
	FakeLatency time.Duration `koanf:"fake_latency" validate:"min=0"`
}

type ServicesConfig struct {
	URL     string        `koanf:"url" validate:"required,url"`
	Timeout time.Duration `koanf:"timeout" validate:"min=10ms"`
}

type ApprovalConfig struct {
	TTL time.Duration `koanf:"ttl" validate:"min=1m"`
}

type FakesConfig struct {
	Port        int           `koanf:"port" validate:"min=1,max=65535"`
	Latency     time.Duration `koanf:"latency" validate:"min=0"`
	FailureRate float64       `koanf:"failure_rate" validate:"min=0,max=1"`
	Seed        uint64        `koanf:"seed"`
}

func defaults() *Config {
	return &Config{
		Server: ServerConfig{
			Port: 18000, InternalPort: 18001,
			ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second,
			RequestTimeout: 10 * time.Second, ShutdownTimeout: 25 * time.Second, MaxBodyBytes: 16 << 10,
			Stream: StreamConfig{
				MaxOpen: 500, PollInterval: time.Second, Heartbeat: 15 * time.Second, WriteTimeout: 5 * time.Second, MaxDuration: 15 * time.Minute,
			},
		},
		Database: DatabaseConfig{
			Port: 5432, SSLMode: "require", MaxOpenConns: 20, MinIdleConns: 2,
			ConnMaxLifetime: 30 * time.Minute, ConnMaxIdleTime: 5 * time.Minute, ConnectTimeout: 5 * time.Second, IdleTxTimeout: 10 * time.Second,
		},
		Auth:      AuthConfig{Provider: "clerk"},
		RateLimit: RateLimitConfig{UserPerSecond: 10, UserBurst: 20, TenantPerSecond: 200, TenantBurst: 400},
		Scheduler: SchedulerConfig{
			OutboxPollInterval: 100 * time.Millisecond, OutboxBatchSize: 200, EventRetention: 30 * 24 * time.Hour,
			RecoveryInterval: 2 * time.Second, MaxRunAge: 48 * time.Hour, CheckpointRetention: 7 * 24 * time.Hour,
		},
		Worker:        WorkerConfig{Concurrency: 200, LeaseTTL: 15 * time.Second, RenewInterval: 5 * time.Second},
		LLM:           LLMConfig{Provider: "fake", Model: "claude-opus-5-6", Timeout: time.Minute, FakeLatency: 500 * time.Millisecond},
		Services:      ServicesConfig{URL: "http://localhost:18020", Timeout: 3 * time.Second},
		Fakes:         FakesConfig{Port: 18020, Latency: 30 * time.Millisecond, Seed: 1},
		Refunds:       policy.Default(),
		Approvals:     ApprovalConfig{TTL: 24 * time.Hour},
		Observability: defaultObservability(),
	}
}

// Load reads settings from the given environment ("KEY=value" entries) on top of the defaults.
// It returns every problem as an error and never exits the process.
func Load(environ []string) (*Config, error) {
	k := koanf.New(".")
	err := k.Load(env.Provider(".", env.Opt{
		Prefix:      EnvPrefix,
		EnvironFunc: func() []string { return environ },
		TransformFunc: func(key, value string) (string, any) {
			key = strings.ToLower(strings.TrimPrefix(key, EnvPrefix))
			key = strings.ReplaceAll(key, "__", ".")
			if key == "server.cors_allowed_origins" {
				return key, strings.Split(value, ",")
			}
			return key, value
		},
	}), nil)
	if err != nil {
		return nil, fmt.Errorf("read environment: %w", err)
	}

	cfg := defaults()
	if err = k.Unmarshal("", cfg); err != nil {
		return nil, fmt.Errorf("parse configuration: %w", err)
	}
	for _, entry := range environ {
		if key, ok := strings.CutPrefix(entry, "ANTHROPIC_API_KEY="); ok {
			cfg.LLM.APIKey = key
		}
	}
	if err = cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	return cfg, nil
}

func (c *Config) validate() error {
	if err := validator.New(validator.WithRequiredStructEnabled()).Struct(c); err != nil {
		return err
	}
	if _, _, err := net.SplitHostPort(c.Redis.Address); err != nil || strings.Contains(c.Redis.Address, "://") {
		return errors.New("redis.address must be host:port, not a URL")
	}
	if c.Worker.RenewInterval*2 > c.Worker.LeaseTTL {
		return errors.New("worker.renew_interval must be at most half of worker.lease_ttl")
	}
	if c.Database.IdleTxTimeout >= c.Worker.LeaseTTL {
		return errors.New("database.idle_tx_timeout must be shorter than worker.lease_ttl")
	}
	if c.Approvals.TTL >= c.Scheduler.MaxRunAge {
		return errors.New("approvals.ttl must be shorter than scheduler.max_run_age")
	}
	if c.IsProduction() && c.Auth.Provider == "local" {
		return errors.New("auth.provider=local is not allowed in production")
	}
	return nil
}

func (c *Config) IsProduction() bool { return c.Primary.Env == EnvProduction }
