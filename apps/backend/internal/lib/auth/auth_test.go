package auth

import (
	"testing"
	"time"

	"github.com/clerk/clerk-sdk-go/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
)

func localConfig(env string) *config.Config {
	return &config.Config{
		Primary: config.Primary{Env: env},
		Auth:    config.AuthConfig{Provider: "local", LocalSecret: "0123456789abcdef0123456789abcdef"},
	}
}

func TestLocalIssuerRefusesProduction(t *testing.T) {
	_, err := NewLocalIssuer(localConfig(config.EnvProduction), clock.System{})
	require.Error(t, err)
}

func TestLocalTokens(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC))
	issuer, err := NewLocalIssuer(localConfig("test"), clk)
	require.NoError(t, err)
	want := Identity{TenantID: "t1", UserID: "u1", Role: RoleCustomer}
	token, err := issuer.Issue(want, time.Hour)
	require.NoError(t, err)

	got, err := issuer.Verify(t.Context(), token)
	require.NoError(t, err)
	assert.Equal(t, want, got)

	t.Run("tampered", func(t *testing.T) {
		_, err := issuer.Verify(t.Context(), token[:len(token)-4]+"AAAA")
		require.ErrorIs(t, err, ErrInvalidToken)
	})
	t.Run("unsigned", func(t *testing.T) {
		unsigned, err := jwt.NewWithClaims(jwt.SigningMethodNone, localClaims{TenantID: "t1", Role: "operator"}).
			SignedString(jwt.UnsafeAllowNoneSignatureType)
		require.NoError(t, err)
		_, err = issuer.Verify(t.Context(), unsigned)
		require.ErrorIs(t, err, ErrInvalidToken)
	})
	t.Run("expired", func(t *testing.T) {
		clk.Advance(2 * time.Hour)
		_, err := issuer.Verify(t.Context(), token)
		require.ErrorIs(t, err, ErrInvalidToken)
	})
	t.Run("unknown role cannot be issued", func(t *testing.T) {
		_, err := issuer.Issue(Identity{TenantID: "t1", UserID: "u1", Role: "root"}, time.Hour)
		require.Error(t, err)
	})
}

func TestClerkClaimsMapToIdentity(t *testing.T) {
	claims := &clerk.SessionClaims{}
	claims.Subject = "user_1"
	claims.ActiveOrganizationID = "org_1"
	claims.ActiveOrganizationRole = "org:support_lead"
	id, err := clerkIdentity(claims)
	require.NoError(t, err)
	assert.Equal(t, Identity{TenantID: "org_1", UserID: "user_1", Role: RoleSupportLead}, id)

	claims.ActiveOrganizationID = ""
	_, err = clerkIdentity(claims)
	require.ErrorIs(t, err, ErrInvalidToken, "a user without an organisation has no tenant")
}
