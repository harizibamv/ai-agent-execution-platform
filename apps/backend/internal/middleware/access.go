package middleware

import (
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/labstack/echo/v4"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/ratelimit"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
)

// Authenticate verifies the bearer token and adds the caller to the request and its logger.
func Authenticate(verifier auth.Verifier) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			scheme, token, found := strings.Cut(c.Request().Header.Get(echo.HeaderAuthorization), " ")
			if !found || !strings.EqualFold(scheme, "Bearer") || token == "" {
				return errs.Unauthorized()
			}
			id, err := verifier.Verify(c.Request().Context(), token)
			if err != nil {
				Logger(c).Info().Err(err).Msg("token rejected")
				return errs.Unauthorized()
			}
			c.Set(identityKey, id)
			setLogger(c, Logger(c).With().Str("tenant_id", id.TenantID).Str("user_id", id.UserID).Logger())
			return next(c)
		}
	}
}

// RateLimit must run after Authenticate, because it limits by verified tenant and user.
func RateLimit(limiter *ratelimit.Limiter, metrics *telemetry.Metrics) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			id := Identity(c)
			d := limiter.Allow(c.Request().Context(), id.TenantID, id.UserID)
			if d.Fallback {
				metrics.RateLimitFallback.Inc()
			}
			if !d.Allowed {
				metrics.RateLimited.WithLabelValues(string(d.Scope)).Inc()
				seconds := max(1, int(math.Ceil(d.RetryAfter.Seconds())))
				c.Response().Header().Set(echo.HeaderRetryAfter, strconv.Itoa(seconds))
				return errs.WithCode(http.StatusTooManyRequests, errs.CodeRateLimited, "Too many requests. Try again later")
			}
			return next(c)
		}
	}
}
