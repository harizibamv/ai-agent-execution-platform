//go:build integration

package ratelimit_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/ratelimit"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

// One token per 1,000 seconds would need a rate below 1/s, so the tests spend bursts much faster than
// they refill: a loop of a few calls takes far less than the second needed to gain one token.
var limits = config.RateLimitConfig{UserPerSecond: 1, UserBurst: 8, TenantPerSecond: 1, TenantBurst: 12}

func allowed(t *testing.T, l *ratelimit.Limiter, tenant, user string, calls int) (n int, last ratelimit.Decision) {
	t.Helper()
	for range calls {
		if last = l.Allow(t.Context(), tenant, user); last.Allowed {
			n++
		}
	}
	return n, last
}

func TestLimitsAreSharedBetweenProcesses(t *testing.T) {
	t.Parallel()
	client := apptest.NewRedis(t)
	first, second := ratelimit.New(client, limits), ratelimit.New(client, limits)
	a, _ := allowed(t, first, "t1", "u1", 5)
	b, last := allowed(t, second, "t1", "u1", 5)
	assert.InDelta(t, limits.UserBurst, a+b, 1)
	assert.Equal(t, ratelimit.ScopeUser, last.Scope)
	assert.Positive(t, last.RetryAfter)
	assert.False(t, last.Fallback)
}

func TestTenantLimitCoversAllUsersAndNoOtherTenant(t *testing.T) {
	t.Parallel()
	l := ratelimit.New(apptest.NewRedis(t), limits)
	total := 0
	var last ratelimit.Decision
	for i := range 20 {
		var n int
		n, last = allowed(t, l, "t1", fmt.Sprint("u", i), 1)
		total += n
	}
	assert.InDelta(t, limits.TenantBurst, total, 1)
	assert.Equal(t, ratelimit.ScopeTenant, last.Scope)
	n, _ := allowed(t, l, "t2", "u1", 1)
	assert.Equal(t, 1, n)
}

func TestRedisFailureFallsBackToAStricterLimit(t *testing.T) {
	t.Parallel()
	l := ratelimit.New(apptest.DeadRedis(t), limits)
	d := l.Allow(t.Context(), "t1", "u1")
	assert.True(t, d.Allowed, "requests still work")
	assert.True(t, d.Fallback)
	n, last := allowed(t, l, "t1", "u1", 50)
	assert.Less(t, n, limits.UserBurst, "but fewer than with Redis")
	assert.False(t, last.Allowed)
}
