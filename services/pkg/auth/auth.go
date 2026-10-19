// Package auth validates Keycloak JWTs and carries the user context between services.
//
// The security model has exactly one trust boundary: api-gateway. It verifies the
// JWT signature against Keycloak's JWKS and converts the token into a UserContext.
// Domain services do not re-verify the token (they never see it) — they read the
// user context from gRPC metadata. What makes that safe is that nothing but the
// gateway can reach them: in compose they are on an internal network with no
// published ports, in Kubernetes an Istio AuthorizationPolicy allows only the
// gateway's service account.
package auth

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"

	commonv1 "pro.bismar/aios/services/gen/bismar/common/v1"
)

// Metadata keys used to propagate the user context over gRPC.
const (
	HeaderSubject   = "x-bismar-subject"
	HeaderUsername  = "x-bismar-username"
	HeaderRoles     = "x-bismar-roles"
	HeaderManagerID = "x-bismar-manager-id"
	HeaderRegion    = "x-bismar-region"
)

// Roles defined in the bismar realm.
const (
	RoleAdmin              = "admin"
	RoleCEO                = "ceo"
	RoleCommercialDirector = "commercial_director"
	RoleFinanceDirector    = "finance_director"
	RoleLogisticsDirector  = "logistics_director"
	RoleSalesManager       = "sales_manager"
	RoleWarehouse          = "warehouse"
	RoleAnalyst            = "analyst"
)

// ErrUnauthenticated is returned when a token is missing or invalid.
var ErrUnauthenticated = errors.New("auth: unauthenticated")

// ErrForbidden is returned when the caller lacks a required role.
var ErrForbidden = errors.New("auth: forbidden")

type contextKey struct{}

// User is the authenticated caller.
type User struct {
	Subject   string
	Username  string
	Roles     []string
	ManagerID string
	Region    string
}

// HasRole reports whether the user has the given realm role.
func (u *User) HasRole(role string) bool {
	if u == nil {
		return false
	}
	return slices.Contains(u.Roles, role)
}

// HasAnyRole reports whether the user has at least one of the given roles.
func (u *User) HasAnyRole(roles ...string) bool {
	if u == nil {
		return false
	}
	for _, r := range roles {
		if slices.Contains(u.Roles, r) {
			return true
		}
	}
	return false
}

// Proto converts the user into the wire representation.
func (u *User) Proto() *commonv1.UserContext {
	if u == nil {
		return nil
	}
	return &commonv1.UserContext{
		Subject:   u.Subject,
		Username:  u.Username,
		Roles:     u.Roles,
		ManagerId: u.ManagerID,
		Region:    u.Region,
	}
}

// NewContext returns a context carrying the user.
func NewContext(ctx context.Context, u *User) context.Context {
	return context.WithValue(ctx, contextKey{}, u)
}

// FromContext extracts the user, if any.
func FromContext(ctx context.Context) (*User, bool) {
	u, ok := ctx.Value(contextKey{}).(*User)
	return u, ok && u != nil
}

// MustFromContext extracts the user or returns ErrUnauthenticated.
func MustFromContext(ctx context.Context) (*User, error) {
	u, ok := FromContext(ctx)
	if !ok {
		return nil, ErrUnauthenticated
	}
	return u, nil
}

// RequireRole returns ErrForbidden unless the user holds one of the roles.
// admin always passes.
func RequireRole(ctx context.Context, roles ...string) (*User, error) {
	u, err := MustFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if u.HasRole(RoleAdmin) || u.HasAnyRole(roles...) {
		return u, nil
	}
	return nil, fmt.Errorf("%w: need one of %v, have %v", ErrForbidden, roles, u.Roles)
}

// Verifier validates Keycloak access tokens offline using the realm's JWKS.
type Verifier struct {
	keyfunc  keyfunc.Keyfunc
	issuer   string
	audience []string
}

// NewVerifier fetches the JWKS and starts refreshing it in the background.
// Keycloak rotates signing keys, so a cached set with no refresh eventually
// rejects every valid token.
func NewVerifier(ctx context.Context, jwksURL, issuer string, audience []string) (*Verifier, error) {
	kf, err := keyfunc.NewDefaultCtx(ctx, []string{jwksURL})
	if err != nil {
		return nil, fmt.Errorf("auth: fetch JWKS from %s: %w", jwksURL, err)
	}
	return &Verifier{keyfunc: kf, issuer: issuer, audience: audience}, nil
}

// keycloakClaims covers the parts of a Keycloak access token we rely on.
type keycloakClaims struct {
	jwt.RegisteredClaims
	PreferredUsername string `json:"preferred_username"`
	RealmAccess       struct {
		Roles []string `json:"roles"`
	} `json:"realm_access"`
	// Custom user attributes, mapped into the token by the realm's protocol mappers.
	ManagerID string `json:"manager_id"`
	Region    string `json:"region"`
}

// Verify parses and validates a raw bearer token and returns the user.
func (v *Verifier) Verify(token string) (*User, error) {
	claims := &keycloakClaims{}
	parsed, err := jwt.ParseWithClaims(token, claims, v.keyfunc.Keyfunc,
		jwt.WithIssuer(v.issuer),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(30*time.Second),
		jwt.WithValidMethods([]string{"RS256", "RS512", "ES256"}),
	)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnauthenticated, err)
	}
	if !parsed.Valid {
		return nil, ErrUnauthenticated
	}
	if len(v.audience) > 0 && !audienceMatches(claims.Audience, v.audience) {
		return nil, fmt.Errorf("%w: audience %v not in %v", ErrUnauthenticated, claims.Audience, v.audience)
	}

	return &User{
		Subject:   claims.Subject,
		Username:  claims.PreferredUsername,
		Roles:     claims.RealmAccess.Roles,
		ManagerID: claims.ManagerID,
		Region:    claims.Region,
	}, nil
}

// HeaderGetter is the small part of a header map that token extraction needs.
// Both net/http.Header and *connect.Header satisfy it, which keeps this package
// independent of the RPC framework.
type HeaderGetter interface {
	Get(key string) string
}

// VerifyHeader validates an "Authorization: Bearer ..." header value.
func (v *Verifier) VerifyHeader(header HeaderGetter) (*User, error) {
	raw := header.Get("Authorization")
	if raw == "" {
		return nil, fmt.Errorf("%w: no Authorization header", ErrUnauthenticated)
	}
	token, ok := strings.CutPrefix(raw, "Bearer ")
	if !ok {
		token, ok = strings.CutPrefix(raw, "bearer ")
	}
	if !ok || token == "" {
		return nil, fmt.Errorf("%w: Authorization header is not a bearer token", ErrUnauthenticated)
	}
	return v.Verify(token)
}

func audienceMatches(got jwt.ClaimStrings, want []string) bool {
	for _, g := range got {
		if slices.Contains(want, g) {
			return true
		}
	}
	return false
}
