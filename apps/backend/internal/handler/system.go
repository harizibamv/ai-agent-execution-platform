package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/labstack/echo/v4"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/middleware"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/server"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/static"
)

const readinessTimeout = 2 * time.Second

type SystemHandler struct {
	server *server.Server
}

func NewSystemHandler(s *server.Server) *SystemHandler { return &SystemHandler{server: s} }

// Live only says that the process answers. It checks no dependency, so a slow database does not
// restart healthy processes.
func (h *SystemHandler) Live(c echo.Context) error {
	return c.JSON(http.StatusOK, map[string]string{"status": "ok"})
}

// Ready says whether to send traffic here. PostgreSQL is required. Redis is only reported, because
// submissions work without it.
func (h *SystemHandler) Ready(c echo.Context) error {
	ctx, cancel := context.WithTimeout(c.Request().Context(), readinessTimeout)
	defer cancel()
	status, checks := http.StatusOK, map[string]string{"database": "ok", "redis": "ok"}
	if err := h.server.Redis.Ping(ctx).Err(); err != nil {
		middleware.Logger(c).Warn().Err(err).Msg("redis is unavailable")
		checks["redis"] = "unavailable"
	}
	if err := h.server.DB.Pool.Ping(ctx); err != nil {
		middleware.Logger(c).Error().Err(err).Msg("database is unavailable")
		status, checks["database"] = http.StatusServiceUnavailable, "unavailable"
	}
	return c.JSON(status, map[string]any{"status": http.StatusText(status), "checks": checks})
}

func (h *SystemHandler) Docs(c echo.Context) error {
	c.Response().Header().Set(echo.HeaderCacheControl, "no-cache")
	return c.HTMLBlob(http.StatusOK, static.OpenAPIPage)
}

func (h *SystemHandler) OpenAPI(c echo.Context) error {
	return c.JSONBlob(http.StatusOK, static.OpenAPISpec)
}
