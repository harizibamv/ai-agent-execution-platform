package config

import "time"

const ServiceName = "agentplatform"

type ObservabilityConfig struct {
	Logging LoggingConfig `koanf:"logging"`
	Tracing TracingConfig `koanf:"tracing"`
}

type LoggingConfig struct {
	Level              string        `koanf:"level" validate:"oneof=debug info warn error"`
	Format             string        `koanf:"format" validate:"oneof=json console"`
	SlowQueryThreshold time.Duration `koanf:"slow_query_threshold" validate:"min=0"`
}

type TracingConfig struct {
	// OTLPEndpoint is an OTLP/HTTP URL such as http://localhost:4318. Empty turns exporting off.
	OTLPEndpoint string  `koanf:"otlp_endpoint" validate:"omitempty,url"`
	SampleRatio  float64 `koanf:"sample_ratio" validate:"min=0,max=1"`
}

func defaultObservability() ObservabilityConfig {
	return ObservabilityConfig{
		Logging: LoggingConfig{Level: "info", Format: "json", SlowQueryThreshold: 100 * time.Millisecond},
		Tracing: TracingConfig{SampleRatio: 1},
	}
}
