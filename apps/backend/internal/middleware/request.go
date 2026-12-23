package middleware

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/sqlerr"
)

const (
	HeaderRequestID = "X-Request-ID"
	identityKey     = "identity"
	loggerKey       = "logger"
)

// A client's request ID is used only if it is short and harmless, because it is written to logs.
var safeRequestID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// Observe adds the request ID, trace, logger, panic recovery, metrics and access log. It must run first.
// It also turns errors into responses, so that the recorded status is the one that was sent.
func Observe(log *zerolog.Logger, metrics *telemetry.Metrics) echo.MiddlewareFunc {
	tracer := otel.Tracer(config.ServiceName)
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			start := time.Now()
			req := c.Request()
			requestID := req.Header.Get(HeaderRequestID)
			if !safeRequestID.MatchString(requestID) {
				requestID = uuid.NewString()
			}
			c.Response().Header().Set(HeaderRequestID, requestID)

			route := c.Path()
			if route == "" {
				route = "unmatched"
			}
			ctx := otel.GetTextMapPropagator().Extract(req.Context(), propagation.HeaderCarrier(req.Header))
			ctx, span := tracer.Start(ctx, req.Method+" "+route, trace.WithSpanKind(trace.SpanKindServer),
				trace.WithAttributes(attribute.String("http.request.method", req.Method), attribute.String("http.route", route)))
			defer span.End()
			c.SetRequest(req.WithContext(ctx))

			setLogger(c, log.With().Str("request_id", requestID).Str("trace_id", span.SpanContext().TraceID().String()).Logger())

			err := callSafely(next, c)
			if err != nil {
				c.Error(err)
			}

			status := c.Response().Status
			took := time.Since(start)
			metrics.HTTPDuration.WithLabelValues(req.Method, route, strconv.Itoa(status)).Observe(took.Seconds())
			span.SetAttributes(attribute.Int("http.response.status_code", status))
			event := Logger(c).Info()
			if status >= http.StatusInternalServerError {
				span.SetStatus(codes.Error, http.StatusText(status))
				event = Logger(c).Error().Err(err)
			}
			event.Str("method", req.Method).Str("route", route).Int("status", status).Dur("duration", took).Msg("request")
			return nil
		}
	}
}

func callSafely(next echo.HandlerFunc, c echo.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if e, ok := r.(error); ok && errors.Is(e, http.ErrAbortHandler) {
				panic(r) // net/http uses this panic to drop a connection on purpose
			}
			Logger(c).Error().Stack().Msg("handler panicked")
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return next(c)
}

// Timeout bounds the work of a request through its context.
func Timeout(d time.Duration) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			ctx, cancel := context.WithTimeout(c.Request().Context(), d)
			defer cancel()
			c.SetRequest(c.Request().WithContext(ctx))
			return next(c)
		}
	}
}

// ErrorHandler sends every error in one shape. Internal details go to the log only.
func ErrorHandler(err error, c echo.Context) {
	if c.Response().Committed {
		return
	}
	var httpErr *errs.HTTPError
	var echoErr *echo.HTTPError
	switch {
	case errors.As(err, &httpErr):
	case errors.As(err, &echoErr):
		httpErr = errs.New(echoErr.Code, http.StatusText(echoErr.Code))
	default:
		httpErr = sqlerr.ToHTTP(err)
	}
	if c.Request().Method == http.MethodHead {
		err = c.NoContent(httpErr.Status)
	} else {
		err = c.JSON(httpErr.Status, httpErr)
	}
	if err != nil {
		Logger(c).Warn().Err(err).Msg("could not send the error response")
	}
}

func setLogger(c echo.Context, log zerolog.Logger) { c.Set(loggerKey, &log) }

// Logger returns the request's logger, which carries the request, trace, tenant and user IDs.
func Logger(c echo.Context) *zerolog.Logger {
	if log, ok := c.Get(loggerKey).(*zerolog.Logger); ok {
		return log
	}
	nop := zerolog.Nop()
	return &nop
}

// Identity returns the verified caller. It is present on every route behind Authenticate.
func Identity(c echo.Context) auth.Identity {
	id, _ := c.Get(identityKey).(auth.Identity)
	return id
}
