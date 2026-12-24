// Package telemetry sets up OpenTelemetry traces and Prometheus metrics. No paid account is needed.
package telemetry

import (
	"context"
	"fmt"
	"net/url"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

// SetupTracing installs the global tracer provider. Without an endpoint, trace IDs still appear in logs.
func SetupTracing(ctx context.Context, cfg *config.Config, mode string, log *zerolog.Logger) (shutdown func(context.Context) error, err error) {
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { log.Warn().Err(err).Msg("telemetry problem") }))
	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.Observability.Tracing.SampleRatio))),
		sdktrace.WithResource(resource.NewSchemaless(
			attribute.String("service.name", config.ServiceName+"-"+mode),
			attribute.String("deployment.environment.name", cfg.Primary.Env),
		)),
	}
	if endpoint := cfg.Observability.Tracing.OTLPEndpoint; endpoint != "" {
		// The setting is a base URL, but the exporter uses a URL as it is.
		target, err := url.JoinPath(endpoint, "v1/traces")
		if err != nil {
			return nil, fmt.Errorf("trace endpoint: %w", err)
		}
		exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(target))
		if err != nil {
			return nil, fmt.Errorf("create trace exporter: %w", err)
		}
		opts = append(opts, sdktrace.WithBatcher(exporter))
	}
	provider := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return provider.Shutdown, nil
}

// Metrics never use tenant or run IDs as labels, which keeps the number of series bounded.
type Metrics struct {
	Registry          *prometheus.Registry
	HTTPDuration      *prometheus.HistogramVec
	RateLimited       *prometheus.CounterVec
	RateLimitFallback prometheus.Counter
	OutboxPublished   *prometheus.CounterVec
	OutboxErrors      prometheus.Counter
	OutboxOldestAge   prometheus.Gauge
	SchedulerLastRun  *prometheus.GaugeVec
	QueueDelay        prometheus.Histogram
	StepDuration      *prometheus.HistogramVec
	RunsFinished      *prometheus.CounterVec
	RunsHeld          prometheus.Gauge
	Recoveries        *prometheus.CounterVec
	FencingRejections prometheus.Counter
	Redispatched      prometheus.Counter
	UnresolvedActions prometheus.Gauge
	OpenStreams       prometheus.Gauge
	RunsActive        *prometheus.GaugeVec
	RunDuration       *prometheus.HistogramVec
	LeaseOverdue      prometheus.Histogram
	ToolCalls         *prometheus.CounterVec
	ModelTokens       *prometheus.CounterVec
	ModelCost         prometheus.Counter
	ModelDuration     *prometheus.HistogramVec
	ModelCallsLost    prometheus.Counter
	ApprovalWait      *prometheus.HistogramVec
	ApprovalsExpired  prometheus.Counter
}

func NewMetrics() *Metrics {
	const ns = config.ServiceName
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Name: "http_request_duration_seconds", Help: "HTTP request duration.",
			Buckets: []float64{.005, .01, .025, .05, .1, .15, .2, .3, .5, 1, 2.5, 5, 10},
		}, []string{"method", "route", "status"}),
		RateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "rate_limited_total", Help: "Requests rejected by the rate limiter.",
		}, []string{"scope"}),
		RateLimitFallback: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Name: "rate_limit_fallback_total", Help: "Requests limited locally because Redis failed.",
		}),
		OutboxPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "outbox_published_total", Help: "Outbox messages published.",
		}, []string{"kind"}),
		OutboxErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Name: "outbox_errors_total", Help: "Failed outbox relay attempts.",
		}),
		OutboxOldestAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: ns, Name: "outbox_oldest_age_seconds", Help: "Age of the oldest unpublished message.",
		}),
		SchedulerLastRun: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: ns, Name: "scheduler_last_success_timestamp_seconds", Help: "When each scheduler job last succeeded.",
		}, []string{"task"}),
		QueueDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: ns, Name: "queue_delay_seconds", Help: "Time from being queued to being claimed.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300},
		}),
		StepDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Name: "step_duration_seconds", Help: "Duration of one step, with its commit.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60},
		}, []string{"kind", "result"}),
		RunsFinished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "runs_finished_total", Help: "Runs ended by a worker, by final state.",
		}, []string{"state"}),
		RunsHeld: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: ns, Name: "runs_held", Help: "Runs this worker holds now.",
		}),
		Recoveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "recoveries_total", Help: "Runs taken from silent workers, by new state.",
		}, []string{"state"}),
		FencingRejections: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Name: "fencing_rejections_total", Help: "Commits rejected because the lease was lost.",
		}),
		Redispatched: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Name: "redispatched_total", Help: "Queued runs whose message was sent again.",
		}),
		UnresolvedActions: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: ns, Name: "unresolved_actions", Help: "Actions of failed runs whose outcome is unknown. Money may have moved.",
		}),
		OpenStreams: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: ns, Name: "open_streams", Help: "Event streams that are open now.",
		}),
		RunsActive: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: ns, Name: "runs_active", Help: "Runs that have not ended, by state. Every scheduler reports all of them.",
		}, []string{"state"}),
		RunDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Name: "run_duration_seconds", Help: "Time from submission to the end, for runs ended by a worker. It includes waiting for approval.",
			Buckets: []float64{.1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 1800, 7200, 86400},
		}, []string{"state"}),
		LeaseOverdue: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: ns, Name: "lease_overdue_seconds", Help: "Time from the end of a silent worker's lease until its run was queued again.",
			Buckets: []float64{.1, .5, 1, 2, 3, 5, 10, 30, 60, 300},
		}),
		ToolCalls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "tool_calls_total", Help: "Tool calls by result. An action is counted once for each state it goes through.",
		}, []string{"tool", "result"}),
		ModelTokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "model_tokens_total", Help: "Tokens used, by kind.",
		}, []string{"kind"}),
		ModelCost: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Name: "model_cost_usd_total", Help: "Cost of model calls that were answered.",
		}),
		ModelDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Name: "model_call_duration_seconds", Help: "Duration of model calls that were answered.",
			Buckets: []float64{.1, .25, .5, 1, 2.5, 5, 10, 20, 40, 60},
		}, []string{"purpose"}),
		ModelCallsLost: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Name: "model_calls_lost_total", Help: "Model calls without an answer. Their whole reservation counts as used.",
		}),
		ApprovalWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Name: "approval_wait_seconds", Help: "Time from the request to the decision.",
			Buckets: []float64{10, 60, 300, 900, 1800, 3600, 7200, 21600, 43200, 86400},
		}, []string{"decision"}),
		ApprovalsExpired: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Name: "approvals_expired_total", Help: "Approvals that nobody decided in time.",
		}),
	}
	m.Registry.MustRegister(
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.HTTPDuration, m.RateLimited, m.RateLimitFallback,
		m.OutboxPublished, m.OutboxErrors, m.OutboxOldestAge, m.SchedulerLastRun,
		m.QueueDelay, m.StepDuration, m.RunsFinished, m.RunsHeld, m.Recoveries, m.FencingRejections, m.Redispatched, m.UnresolvedActions, m.OpenStreams,
		m.RunsActive, m.RunDuration, m.LeaseOverdue, m.ToolCalls, m.ModelTokens, m.ModelCost, m.ModelDuration, m.ModelCallsLost,
		m.ApprovalWait, m.ApprovalsExpired,
	)
	// Start the counters that alerts use at zero. Prometheus cannot see the first event of a series that begins with it.
	for _, state := range []model.State{model.StateQueued, model.StateFailed} {
		m.Recoveries.WithLabelValues(string(state))
	}
	for _, state := range []model.State{model.StateCompleted, model.StateFailed, model.StateCancelled, model.StateTimedOut} {
		m.RunsFinished.WithLabelValues(string(state))
	}
	return m
}

// WatchPool exposes connection pool use.
func (m *Metrics) WatchPool(pool *pgxpool.Pool) {
	gauge := func(name, help string, value func(*pgxpool.Stat) int32) {
		m.Registry.MustRegister(prometheus.NewGaugeFunc(
			prometheus.GaugeOpts{Namespace: config.ServiceName, Name: name, Help: help},
			func() float64 { return float64(value(pool.Stat())) },
		))
	}
	gauge("db_connections_in_use", "Database connections in use.", (*pgxpool.Stat).AcquiredConns)
	gauge("db_connections_open", "Open database connections.", (*pgxpool.Stat).TotalConns)
	gauge("db_connections_max", "Maximum database connections.", (*pgxpool.Stat).MaxConns)
}
