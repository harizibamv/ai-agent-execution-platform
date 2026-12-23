package logger

import (
	"io"
	"os"
	"time"

	"github.com/rs/zerolog"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
)

func New(cfg *config.Config, mode string) zerolog.Logger {
	return NewWithWriter(cfg, mode, os.Stdout)
}

func NewWithWriter(cfg *config.Config, mode string, out io.Writer) zerolog.Logger {
	level, err := zerolog.ParseLevel(cfg.Observability.Logging.Level)
	if err != nil {
		level = zerolog.InfoLevel
	}
	if cfg.Observability.Logging.Format == "console" {
		out = zerolog.ConsoleWriter{Out: out, TimeFormat: time.TimeOnly}
	}
	return zerolog.New(out).Level(level).With().
		Timestamp().
		Str("service", config.ServiceName).
		Str("mode", mode).
		Str("env", cfg.Primary.Env).
		Logger()
}
