// Command agentplatform runs one part of the platform, chosen by its first argument.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/rs/zerolog"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/agent"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/external"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/fakes"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/job"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/notify"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/llm"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/logger"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/router"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/runner"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/server"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/service"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/tools"
)

const usage = `usage: agentplatform <mode>

  api        serve the HTTP API
  worker     run agents
  scheduler  relay the outbox and apply retention rules
  fakes      serve invented orders, deliveries, policies, refunds and messages (development only)
  migrate    apply database migrations and exit (-seed-dev tenant1,tenant2 also creates tenants)
  token      print a development token (-tenant, -user, -role, -ttl)`

func main() {
	// Containers are stopped with SIGTERM, so it must drain work just as Ctrl+C does.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read .env: %w", err)
	}
	cfg, err := config.Load(os.Environ())
	if err != nil {
		return err
	}
	switch mode, rest := args[0], args[1:]; mode {
	case "api", "scheduler", "worker":
		return serve(ctx, cfg, mode)
	case "fakes":
		return serveFakes(ctx, cfg)
	case "migrate":
		return migrate(ctx, cfg, rest)
	case "token":
		return token(cfg, rest)
	default:
		return fmt.Errorf("unknown mode %q\n%s", mode, usage)
	}
}

func serve(ctx context.Context, cfg *config.Config, mode string) (err error) {
	log := logger.New(cfg, mode)
	stopTracing, err := telemetry.SetupTracing(ctx, cfg, mode, &log)
	if err != nil {
		return err
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err = errors.Join(err, stopTracing(flushCtx))
	}()

	srv, err := server.New(ctx, cfg, &log)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, srv.Close()) }() // after server.Run has drained everything

	components := []server.Component{server.HTTP(&cfg.Server, cfg.Server.InternalPort, router.NewInternal(srv))}
	switch mode {
	case "api":
		verifier, err := auth.NewVerifier(cfg, clock.System{})
		if err != nil {
			return err
		}
		hub := notify.NewHub(srv.Redis)
		components = append(components, hub.Run, server.HTTP(&cfg.Server, cfg.Server.Port,
			router.NewAPI(srv, hub, verifier, clock.System{}, idgen.V7{})))
	case "worker":
		component, err := newWorker(cfg, srv, &log)
		if err != nil {
			return err
		}
		components = append(components, component...)
	case "scheduler":
		components = append(components, service.NewScheduler(cfg.Scheduler,
			repository.NewOutboxRepository(srv.DB), repository.NewMaintenanceRepository(srv.DB),
			repository.NewRecoveryRepository(srv.DB, clock.System{}, idgen.V7{}),
			repository.NewUsageRepository(srv.DB, clock.System{}), job.NewPublisher(srv.Redis), newRegistry(cfg, srv.Metrics), clock.System{}, srv.Metrics, &log).Run)
	}
	log.Info().Msg("started")
	err = server.Run(ctx, cfg.Server.ShutdownTimeout+5*time.Second, components...)
	log.Info().Err(err).Msg("stopped")
	return err
}

func newRegistry(cfg *config.Config, metrics *telemetry.Metrics) *tools.Registry {
	return tools.NewRegistry(tools.HTTPServices(external.NewClient(cfg.Services.URL, cfg.Services.Timeout)), cfg.Refunds).Count(metrics.ToolCalls)
}

func newWorker(cfg *config.Config, srv *server.Server, log *zerolog.Logger) ([]server.Component, error) {
	var provider llm.Provider = llm.Fake{Latency: cfg.LLM.FakeLatency}
	if cfg.LLM.Provider == "anthropic" {
		provider = llm.NewAnthropic(cfg.LLM.APIKey, cfg.LLM.Model, cfg.LLM.Timeout)
	}
	a, err := agent.New(agent.Deps{
		Provider: llm.Retrying{Provider: provider}, Registry: newRegistry(cfg, srv.Metrics), Actions: repository.NewActionRepository(srv.DB),
		Clock: clock.System{}, IDs: idgen.V7{}, ApprovalTTL: cfg.Approvals.TTL,
	})
	if err != nil {
		return nil, err
	}
	owner, err := idgen.V7{}.New()
	if err != nil {
		return nil, fmt.Errorf("create worker id: %w", err)
	}
	log.Info().Stringer("worker", owner).Str("model", provider.Model()).Int("concurrency", cfg.Worker.Concurrency).Msg("worker ready")
	hints := notify.NewPublisher(srv.Redis)
	r := runner.New(runner.Config{
		Notify: hints.Notify,
		Owner:  owner.String(), LeaseTTL: cfg.Worker.LeaseTTL, RenewEvery: cfg.Worker.RenewInterval, RetryDelay: 200 * time.Millisecond,
	}, repository.NewRunRepository(srv.DB, clock.System{}, idgen.V7{}).ReservingFor(a.CallBudget()), a, srv.Metrics, log)
	consume := job.NewConsumer(srv.Redis, cfg.Worker.Concurrency, cfg.Server.ShutdownTimeout, log)
	return []server.Component{hints.Run, func(ctx context.Context) error { return r.Run(ctx, consume) }}, nil
}

func serveFakes(ctx context.Context, cfg *config.Config) error {
	if cfg.IsProduction() {
		return errors.New("the fake services are not allowed in production")
	}
	services := fakes.New(fakes.Options{Latency: cfg.Fakes.Latency, FailureRate: cfg.Fakes.FailureRate, Seed: cfg.Fakes.Seed})
	return server.Run(ctx, cfg.Server.ShutdownTimeout, server.HTTP(&cfg.Server, cfg.Fakes.Port, services.Handler()))
}

func migrate(ctx context.Context, cfg *config.Config, args []string) error {
	flags := flag.NewFlagSet("migrate", flag.ContinueOnError)
	seed := flags.String("seed-dev", "", "comma-separated development tenants to create")
	if err := flags.Parse(args); err != nil {
		return err
	}
	log := logger.New(cfg, "migrate")
	if err := database.Migrate(ctx, &log, cfg); err != nil {
		return err
	}
	if *seed == "" {
		return nil
	}
	return database.SeedDevelopment(ctx, cfg, strings.Split(*seed, ",")...)
}

func token(cfg *config.Config, args []string) error {
	flags := flag.NewFlagSet("token", flag.ContinueOnError)
	tenant := flags.String("tenant", "demo", "tenant ID")
	user := flags.String("user", "cust_1", "user ID")
	role := flags.String("role", string(auth.RoleCustomer), "customer, support_agent, support_lead or operator")
	ttl := flags.Duration("ttl", time.Hour, "lifetime")
	if err := flags.Parse(args); err != nil {
		return err
	}
	issuer, err := auth.NewLocalIssuer(cfg, clock.System{})
	if err != nil {
		return err
	}
	signed, err := issuer.Issue(auth.Identity{TenantID: *tenant, UserID: *user, Role: auth.Role(*role)}, *ttl)
	if err != nil {
		return err
	}
	fmt.Println(signed)
	return nil
}
