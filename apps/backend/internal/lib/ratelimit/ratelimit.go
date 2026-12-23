// Package ratelimit limits requests per user and per tenant with token buckets in Redis.
package ratelimit

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
)

type Scope string

const (
	ScopeUser   Scope = "user"
	ScopeTenant Scope = "tenant"
)

type Decision struct {
	Allowed    bool
	Scope      Scope // the limit that was hit
	RetryAfter time.Duration
	Fallback   bool // Redis failed and the local limiter decided
}

// Both buckets are checked in one script, and tokens are taken only if both allow the request.
// The hash tag keeps both keys in one Redis Cluster slot. The script uses the Redis clock.
var script = redis.NewScript(`
local t = redis.call('TIME')
local now = t[1] + t[2] / 1000000
local tokens = {}
for i = 1, 2 do
  local rate, burst = tonumber(ARGV[i * 2 - 1]), tonumber(ARGV[i * 2])
  local b = redis.call('HMGET', KEYS[i], 'n', 't')
  local n = math.min(burst, (tonumber(b[1]) or burst) + math.max(0, now - (tonumber(b[2]) or now)) * rate)
  if n < 1 then return {i, math.ceil((1 - n) / rate * 1000)} end
  tokens[i] = n - 1
end
for i = 1, 2 do
  redis.call('HSET', KEYS[i], 'n', tostring(tokens[i]), 't', string.format('%.6f', now))
  redis.call('EXPIRE', KEYS[i], math.ceil(tonumber(ARGV[i * 2]) / tonumber(ARGV[i * 2 - 1])) + 1)
end
return {0, 0}`)

const (
	redisTimeout = 100 * time.Millisecond
	// The local limiter is stricter because every process has its own.
	fallbackDivisor = 4
	maxLocalEntries = 10_000
)

type Limiter struct {
	client redis.UniversalClient
	cfg    config.RateLimitConfig

	mu    sync.Mutex
	local map[string]*rate.Limiter
}

func New(client redis.UniversalClient, cfg config.RateLimitConfig) *Limiter {
	return &Limiter{client: client, cfg: cfg, local: make(map[string]*rate.Limiter)}
}

// Allow never returns an error: when Redis fails, a stricter in-process limit decides.
func (l *Limiter) Allow(ctx context.Context, tenantID, userID string) Decision {
	ctx, cancel := context.WithTimeout(ctx, redisTimeout)
	defer cancel()
	keys := []string{
		fmt.Sprintf("rl:{%s}:u:%s", tenantID, userID),
		fmt.Sprintf("rl:{%s}:t", tenantID),
	}
	reply, err := script.Run(ctx, l.client, keys,
		l.cfg.UserPerSecond, l.cfg.UserBurst, l.cfg.TenantPerSecond, l.cfg.TenantBurst).Int64Slice()
	if err != nil || len(reply) != 2 {
		return l.allowLocally(tenantID, userID)
	}
	retry := time.Duration(reply[1]) * time.Millisecond
	switch reply[0] {
	case 0:
		return Decision{Allowed: true}
	case 1:
		return Decision{Scope: ScopeUser, RetryAfter: retry}
	default:
		return Decision{Scope: ScopeTenant, RetryAfter: retry}
	}
}

func (l *Limiter) allowLocally(tenantID, userID string) Decision {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.local) >= maxLocalEntries {
		clear(l.local) // bounded memory matters more than precision during an outage
	}
	if !l.bucket("t:"+tenantID, l.cfg.TenantPerSecond, l.cfg.TenantBurst).Allow() {
		return Decision{Scope: ScopeTenant, RetryAfter: time.Second, Fallback: true}
	}
	if !l.bucket("u:"+tenantID+":"+userID, l.cfg.UserPerSecond, l.cfg.UserBurst).Allow() {
		return Decision{Scope: ScopeUser, RetryAfter: time.Second, Fallback: true}
	}
	return Decision{Allowed: true, Fallback: true}
}

func (l *Limiter) bucket(key string, perSecond, burst int) *rate.Limiter {
	b, ok := l.local[key]
	if !ok {
		b = rate.NewLimiter(rate.Limit(float64(perSecond)/fallbackDivisor), max(1, burst/fallbackDivisor))
		l.local[key] = b
	}
	return b
}
