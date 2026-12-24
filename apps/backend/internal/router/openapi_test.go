package router

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/notify"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/server"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/static"
)

func TestOpenAPIMatchesRoutes(t *testing.T) {
	log := zerolog.Nop()
	s := &server.Server{Config: &config.Config{}, Logger: &log, DB: &database.Database{}, Metrics: telemetry.NewMetrics()}
	var routes []string
	for _, r := range NewAPI(s, notify.NewHub(nil), nil, clock.System{}, idgen.V7{}).Routes() {
		if strings.HasPrefix(r.Method, "echo_") {
			continue // not-found handlers that Echo adds to groups
		}
		parts := strings.Split(r.Path, "/")
		for i, p := range parts {
			if name, ok := strings.CutPrefix(p, ":"); ok {
				parts[i] = "{" + name + "}"
			}
		}
		routes = append(routes, r.Method+" "+strings.Join(parts, "/"))
	}

	var spec struct {
		Paths map[string]map[string]any `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(static.OpenAPISpec, &spec))
	var documented []string
	for path, operations := range spec.Paths {
		for method := range operations {
			documented = append(documented, strings.ToUpper(method)+" "+path)
		}
	}
	slices.Sort(routes)
	slices.Sort(documented)
	assert.Equal(t, documented, routes)
}
