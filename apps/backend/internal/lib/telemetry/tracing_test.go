package telemetry

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
)

func TestSpansReachTheConfiguredEndpoint(t *testing.T) {
	paths := make(chan string, 10)
	collector := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { paths <- r.URL.Path }))
	defer collector.Close()
	cfg := &config.Config{}
	cfg.Observability.Tracing = config.TracingConfig{OTLPEndpoint: collector.URL, SampleRatio: 1}
	log := zerolog.Nop()
	flush, err := SetupTracing(t.Context(), cfg, "test", &log)
	require.NoError(t, err)
	_, span := otel.Tracer("test").Start(t.Context(), "work")
	span.End()
	require.NoError(t, flush(t.Context()))
	select {
	case path := <-paths:
		assert.Equal(t, "/v1/traces", path)
	case <-time.After(5 * time.Second):
		t.Fatal("nothing was sent")
	}
}
