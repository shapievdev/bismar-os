package auth

import (
	"context"
	"errors"
	"strings"

	connect "connectrpc.com/connect/v2"
)

// GatewayInterceptor verifies the Keycloak JWT on inbound requests to
// api-gateway and puts the resulting user into the context. Procedures listed
// in `public` skip verification.
func GatewayInterceptor(v *Verifier, public []string) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			if isPublic(spec.Procedure, public) {
				return next(ctx, spec, stream)
			}

			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeInternal,
					"auth: no call info on the server context")
			}

			user, err := v.VerifyHeader(info.RequestHeader())
			if err != nil {
				return connect.NewError(connect.CodeUnauthenticated,
					"authentication failed").WithCause(err)
			}
			return next(NewContext(ctx, user), spec, stream)
		}
	}
}

// PropagateInterceptor is a client-side interceptor for api-gateway: it copies
// the user context from the request context into request headers so downstream
// services see who the caller is without handling the token themselves.
func PropagateInterceptor() connect.ClientInterceptor {
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			user, ok := FromContext(ctx)
			if !ok {
				return next(ctx, spec)
			}
			info, ok := connect.CallInfoForClientContext(ctx)
			if !ok {
				// No client call info means the caller did not open a client
				// context. The downstream service will then reject the call,
				// which is the right outcome — better than silently dropping
				// the user identity and running with no authorization at all.
				return next(ctx, spec)
			}
			h := info.RequestHeader()
			h.Set(HeaderSubject, user.Subject)
			h.Set(HeaderUsername, user.Username)
			h.Set(HeaderRoles, strings.Join(user.Roles, ","))
			h.Set(HeaderManagerID, user.ManagerID)
			h.Set(HeaderRegion, user.Region)
			return next(ctx, spec)
		}
	}
}

// ReceiveInterceptor is the server-side counterpart for domain services: it
// reconstructs the user from the headers set by api-gateway.
//
// It deliberately does not verify a signature — see the package comment for why
// that is safe, and what enforces it (network isolation in compose, an Istio
// AuthorizationPolicy in Kubernetes).
func ReceiveInterceptor(required bool) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok {
				if required {
					return connect.NewError(connect.CodeInternal,
						"auth: no call info on the server context")
				}
				return next(ctx, spec, stream)
			}

			h := info.RequestHeader()
			subject := h.Get(HeaderSubject)
			if subject == "" {
				if required {
					return connect.NewError(connect.CodeUnauthenticated,
						"auth: no user context propagated from api-gateway")
				}
				return next(ctx, spec, stream)
			}

			user := &User{
				Subject:   subject,
				Username:  h.Get(HeaderUsername),
				Roles:     splitRoles(h.Get(HeaderRoles)),
				ManagerID: h.Get(HeaderManagerID),
				Region:    h.Get(HeaderRegion),
			}
			return next(NewContext(ctx, user), spec, stream)
		}
	}
}

// ErrorInterceptor maps package-level sentinel errors onto Connect codes so
// that handlers can simply return them.
//
// Without it a plain Go error reaches the client as CodeUnknown with no
// message — Connect v2 only serialises locally authored *connect.Error — which
// would turn "you lack the required role" into "something went wrong".
func ErrorInterceptor() connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			err := next(ctx, spec, stream)
			if err == nil {
				return nil
			}

			var connErr *connect.Error
			if errors.As(err, &connErr) {
				return err
			}
			switch {
			case errors.Is(err, ErrUnauthenticated):
				return connect.NewError(connect.CodeUnauthenticated,
					"authentication required").WithCause(err)
			case errors.Is(err, ErrForbidden):
				return connect.NewError(connect.CodePermissionDenied,
					err.Error()).WithCause(err)
			default:
				return err
			}
		}
	}
}

func splitRoles(raw string) []string {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func isPublic(procedure string, public []string) bool {
	for _, p := range public {
		if procedure == p || strings.HasPrefix(procedure, p) {
			return true
		}
	}
	return false
}
