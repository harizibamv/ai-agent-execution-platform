package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validEnv(extra ...string) []string {
	return append([]string{
		"AGENTPLATFORM_PRIMARY__ENV=local",
		"AGENTPLATFORM_DATABASE__HOST=db",
		"AGENTPLATFORM_DATABASE__USER=app",
		"AGENTPLATFORM_DATABASE__NAME=agentplatform",
		"AGENTPLATFORM_REDIS__ADDRESS=redis:6379",
		"AGENTPLATFORM_AUTH__PROVIDER=local",
		"AGENTPLATFORM_AUTH__LOCAL_SECRET=0123456789abcdef0123456789abcdef",
	}, extra...)
}

func TestLoadAppliesEnvironmentOverDefaults(t *testing.T) {
	cfg, err := Load(validEnv(
		"AGENTPLATFORM_DATABASE__MAX_OPEN_CONNS=7",
		"AGENTPLATFORM_SERVER__WRITE_TIMEOUT=45s",
		"AGENTPLATFORM_SERVER__CORS_ALLOWED_ORIGINS=http://a.test,http://b.test",
	))
	require.NoError(t, err)
	assert.Equal(t, int32(7), cfg.Database.MaxOpenConns)
	assert.Equal(t, 45*time.Second, cfg.Server.WriteTimeout)
	assert.Equal(t, []string{"http://a.test", "http://b.test"}, cfg.Server.CORSAllowedOrigins)
	assert.Equal(t, 18000, cfg.Server.Port, "default kept")
}

func TestLoadReturnsErrorsInsteadOfExiting(t *testing.T) {
	cases := map[string][]string{
		"missing everything":         {},
		"redis URL, not host:port":   validEnv("AGENTPLATFORM_REDIS__ADDRESS=redis://localhost:6379"),
		"local issuer in production": validEnv("AGENTPLATFORM_PRIMARY__ENV=production"),
		"short local secret":         validEnv("AGENTPLATFORM_AUTH__LOCAL_SECRET=short"),
		"unparseable duration":       validEnv("AGENTPLATFORM_SERVER__READ_TIMEOUT=soon"),
		"clerk without a key":        validEnv("AGENTPLATFORM_AUTH__PROVIDER=clerk"),
		"real model without a key":   validEnv("AGENTPLATFORM_LLM__PROVIDER=anthropic"),
		"unknown model provider":     validEnv("AGENTPLATFORM_LLM__PROVIDER=other"),
	}
	for name, environ := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Load(environ)
			require.Error(t, err)
		})
	}
}

func TestTheRealModelMustBeChosenExplicitly(t *testing.T) {
	cfg, err := Load(validEnv("ANTHROPIC_API_KEY=key"))
	require.NoError(t, err)
	assert.Equal(t, "fake", cfg.LLM.Provider, "a key alone never costs money")
	cfg, err = Load(validEnv("ANTHROPIC_API_KEY=key", "AGENTPLATFORM_LLM__PROVIDER=anthropic"))
	require.NoError(t, err)
	assert.Equal(t, "key", cfg.LLM.APIKey)
}
