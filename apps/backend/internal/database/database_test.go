package database

import (
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
)

// The boilerplate read these settings but never applied them.
func TestPoolSettingsAreApplied(t *testing.T) {
	log := zerolog.Nop()
	cfg := &config.Config{Database: config.DatabaseConfig{
		Host: "db.test", Port: 5433, User: "a@b/c", Password: "p w+d/@:?", Name: "x", SSLMode: "disable",
		MaxOpenConns: 7, MinIdleConns: 3, ConnMaxLifetime: time.Minute, ConnMaxIdleTime: 20 * time.Second,
		ConnectTimeout: 2 * time.Second,
	}}
	pc, err := poolConfig(cfg, &log)
	require.NoError(t, err)
	assert.Equal(t, int32(7), pc.MaxConns)
	assert.Equal(t, int32(3), pc.MinIdleConns)
	assert.Equal(t, time.Minute, pc.MaxConnLifetime)
	assert.Equal(t, 20*time.Second, pc.MaxConnIdleTime)
	assert.Equal(t, 2*time.Second, pc.ConnConfig.ConnectTimeout)
	assert.Equal(t, "a@b/c", pc.ConnConfig.User, "user name survives escaping")
	assert.Equal(t, "p w+d/@:?", pc.ConnConfig.Password, "password survives escaping")
}
