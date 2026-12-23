// Package telemetry sets up OpenTelemetry traces and Prometheus metrics. No paid account is needed.
package telemetry

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
)

// SetupTracing installs the global tracer provider. Without an endpoint, trace IDs still appear in logs.
func SetupTracing(ctx context.Context, cfg *config.Config, mode string) (shutdown func(context.Context) error, err error) {
	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.Observability.Tracing.SampleRatio))),
		sdktrace.WithResource(resource.NewSchemaless(
			attribute.String("service.name", config.ServiceName+"-"+mode),
			attribute.String("deployment.environment.name", cfg.Primary.Env),
		)),
	}
	if endpoint := cfg.Observability.Tracing.OTLPEndpoint; endpoint != "" {
		exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint))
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
		}, []string{"job"}),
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
	}
	m.Registry.MustRegister(
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.HTTPDuration, m.RateLimited, m.RateLimitFallback,
		m.OutboxPublished, m.OutboxErrors, m.OutboxOldestAge, m.SchedulerLastRun,
		m.QueueDelay, m.StepDuration, m.RunsFinished, m.RunsHeld, m.Recoveries, m.FencingRejections, m.Redispatched, m.UnresolvedActions,
	)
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
