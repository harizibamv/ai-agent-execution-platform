// Package auth verifies bearer tokens. Tenant and user always come from here, never from a request body.
package auth

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/clerk/clerk-sdk-go/v2"
	"github.com/clerk/clerk-sdk-go/v2/jwks"
	clerkjwt "github.com/clerk/clerk-sdk-go/v2/jwt"
	"github.com/golang-jwt/jwt/v5"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
)

type Role string

const (
	RoleCustomer     Role = "customer"
	RoleSupportAgent Role = "support_agent"
	RoleSupportLead  Role = "support_lead"
	RoleOperator     Role = "operator"
)

func Roles() []Role { return []Role{RoleCustomer, RoleSupportAgent, RoleSupportLead, RoleOperator} }

func (r Role) Valid() bool { return slices.Contains(Roles(), r) }

type Identity struct {
	TenantID string
	UserID   string
	Role     Role
}

// SeesWholeTenant is false for customers, who may only see their own runs.
func (i Identity) SeesWholeTenant() bool { return i.Role != RoleCustomer }

var ErrInvalidToken = errors.New("invalid token")

type Verifier interface {
	Verify(ctx context.Context, token string) (Identity, error)
}

func newIdentity(tenantID, userID, role string) (Identity, error) {
	id := Identity{TenantID: tenantID, UserID: userID, Role: Role(role)}
	if id.TenantID == "" || id.UserID == "" || !id.Role.Valid() {
		return Identity{}, fmt.Errorf("%w: tenant, user or role is missing", ErrInvalidToken)
	}
	return id, nil
}

// NewVerifier returns the configured verifier.
func NewVerifier(cfg *config.Config, clk clock.Clock) (Verifier, error) {
	if cfg.Auth.Provider == "local" {
		return NewLocalIssuer(cfg, clk)
	}
	backend := clerk.NewBackend(&clerk.BackendConfig{Key: &cfg.Auth.ClerkSecretKey})
	return &clerkVerifier{keys: &jwks.Client{Backend: backend}, clock: clk}, nil
}

const (
	localIssuer   = "agentplatform-local"
	localAudience = "agentplatform"
)

type localClaims struct {
	TenantID string `json:"tenant_id"`
	Role     string `json:"role"`
	jwt.RegisteredClaims
}

// LocalIssuer signs and verifies tokens for development and tests.
type LocalIssuer struct {
	secret []byte
	clock  clock.Clock
}

// NewLocalIssuer refuses to work in production, independently of the check in the config package.
func NewLocalIssuer(cfg *config.Config, clk clock.Clock) (*LocalIssuer, error) {
	if cfg.IsProduction() {
		return nil, errors.New("the local token issuer cannot run in production")
	}
	if len(cfg.Auth.LocalSecret) < 32 {
		return nil, errors.New("the local token secret must have at least 32 characters")
	}
	return &LocalIssuer{secret: []byte(cfg.Auth.LocalSecret), clock: clk}, nil
}

func (l *LocalIssuer) Issue(id Identity, ttl time.Duration) (string, error) {
	if _, err := newIdentity(id.TenantID, id.UserID, string(id.Role)); err != nil {
		return "", err
	}
	now := l.clock.Now()
	return jwt.NewWithClaims(jwt.SigningMethodHS256, localClaims{
		TenantID: id.TenantID,
		Role:     string(id.Role),
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: localIssuer, Subject: id.UserID, Audience: jwt.ClaimStrings{localAudience},
			IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
		},
	}).SignedString(l.secret)
}

func (l *LocalIssuer) Verify(_ context.Context, token string) (Identity, error) {
	var claims localClaims
	_, err := jwt.ParseWithClaims(token, &claims,
		func(*jwt.Token) (any, error) { return l.secret, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(localIssuer), jwt.WithAudience(localAudience),
		jwt.WithExpirationRequired(), jwt.WithTimeFunc(l.clock.Now),
	)
	if err != nil {
		return Identity{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	return newIdentity(claims.TenantID, claims.Subject, claims.Role)
}

// clerkVerifier maps a Clerk organisation to a tenant and the organisation role to a platform role.
type clerkVerifier struct {
	keys  *jwks.Client
	clock clock.Clock
}

func (v *clerkVerifier) Verify(ctx context.Context, token string) (Identity, error) {
	claims, err := clerkjwt.Verify(ctx, &clerkjwt.VerifyParams{Token: token, JWKSClient: v.keys, Clock: v.clock})
	if err != nil {
		return Identity{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	return clerkIdentity(claims)
}

func clerkIdentity(claims *clerk.SessionClaims) (Identity, error) {
	const prefix = "org:"
	role := claims.ActiveOrganizationRole
	if len(role) > len(prefix) && role[:len(prefix)] == prefix {
		role = role[len(prefix):]
	}
	return newIdentity(claims.ActiveOrganizationID, claims.Subject, role)
}
