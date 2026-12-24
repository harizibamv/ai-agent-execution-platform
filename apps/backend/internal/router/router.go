package router

import (
	"net/http"

	"github.com/labstack/echo/v4"
	echomw "github.com/labstack/echo/v4/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/handler"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/notify"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/ratelimit"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/middleware"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/server"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/service"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/validation"
)

func base(s *server.Server) *echo.Echo {
	e := echo.New()
	e.HideBanner, e.HidePort = true, true
	e.JSONSerializer = validation.StrictJSON{}
	e.HTTPErrorHandler = middleware.ErrorHandler
	e.Use(middleware.Observe(s.Logger, s.Metrics))
	return e
}

// NewAPI builds the public API.
func NewAPI(s *server.Server, hub *notify.Hub, verifier auth.Verifier, clk clock.Clock, ids idgen.Generator) *echo.Echo {
	runs := service.NewExecutionService(repository.NewExecutionRepository(s.DB), repository.NewControlRepository(s.DB, clk, ids),
		repository.NewActionRepository(s.DB), clk, ids)
	executions := handler.NewExecutionHandler(runs)
	streams := handler.NewStreamHandler(runs, hub, s.Config.Server.Stream, s.Config.Server.RequestTimeout, s.Metrics.OpenStreams)
	approvals := handler.NewApprovalHandler(service.NewApprovalService(repository.NewApprovalRepository(s.DB, clk, ids), s.Metrics.ApprovalWait))
	usage := handler.NewUsageHandler(service.NewUsageService(repository.NewUsageRepository(s.DB, clk)))
	system := handler.NewSystemHandler(s)

	e := base(s)
	e.Use(
		echomw.Secure(),
		echomw.CORSWithConfig(echomw.CORSConfig{
			AllowOrigins: s.Config.Server.CORSAllowedOrigins,
			AllowHeaders: []string{echo.HeaderAuthorization, echo.HeaderContentType, handler.HeaderIdempotencyKey},
			// Without configured origins, no other site may call the API from a browser.
			Skipper: func(echo.Context) bool { return len(s.Config.Server.CORSAllowedOrigins) == 0 },
		}),
		limitBody(s.Config.Server.MaxBodyBytes),
	)
	e.GET("/healthz", system.Live)
	e.GET("/readyz", system.Ready)
	e.GET("/docs", system.Docs)
	e.GET("/openapi.json", system.OpenAPI)

	authenticate := middleware.Authenticate(verifier)
	limitRate := middleware.RateLimit(ratelimit.New(s.Redis, s.Config.RateLimit), s.Metrics)
	// A stream stays open for longer than any other request may take.
	e.GET("/api/v1/executions/:id/events", streams.Events, authenticate, limitRate)
	v1 := e.Group("/api/v1", middleware.Timeout(s.Config.Server.RequestTimeout), authenticate, limitRate)
	v1.POST("/executions", handler.Handle(http.StatusAccepted, executions.Submit))
	v1.GET("/executions", handler.Handle(http.StatusOK, executions.List))
	v1.GET("/executions/:id", handler.Handle(http.StatusOK, executions.Get))
	v1.POST("/executions/:id/cancel", handler.Handle(http.StatusAccepted, executions.Cancel))
	v1.POST("/executions/:id/pause", handler.Handle(http.StatusAccepted, executions.Pause))
	v1.POST("/executions/:id/resume", handler.Handle(http.StatusAccepted, executions.Resume))
	v1.GET("/usage", handler.Handle(http.StatusOK, usage.Get))
	v1.GET("/approvals", handler.Handle(http.StatusOK, approvals.List))
	v1.GET("/approvals/:id", handler.Handle(http.StatusOK, approvals.Get))
	v1.POST("/approvals/:id/decision", handler.Handle(http.StatusOK, approvals.Decide))
	return e
}

// NewInternal builds the metrics and health endpoints, which must not be exposed publicly.
func NewInternal(s *server.Server) *echo.Echo {
	system := handler.NewSystemHandler(s)
	e := base(s)
	e.GET("/healthz", system.Live)
	e.GET("/readyz", system.Ready)
	e.GET("/metrics", echo.WrapHandler(promhttp.HandlerFor(s.Metrics.Registry, promhttp.HandlerOpts{})))
	return e
}

func limitBody(maxBytes int64) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			c.Request().Body = http.MaxBytesReader(c.Response(), c.Request().Body, maxBytes)
			return next(c)
		}
	}
}
