package auth

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"
)

// GatewayInterceptor verifies the Keycloak JWT on inbound requests to api-gateway
// and puts the resulting user into the context. Paths in `public` skip verification.
func GatewayInterceptor(v *Verifier, public []string) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if isPublic(req.Spec().Procedure, public) {
				return next(ctx, req)
			}
			user, err := v.VerifyHeader(req.Header())
			if err != nil {
				return nil, connect.NewError(connect.CodeUnauthenticated, err)
			}
			return next(NewContext(ctx, user), req)
		}
	}
}

// PropagateInterceptor is a client-side interceptor for api-gateway: it copies the
// user context from the request context into gRPC metadata so downstream services
// see who the caller is without handling the token themselves.
func PropagateInterceptor() connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if user, ok := FromContext(ctx); ok {
				h := req.Header()
				h.Set(HeaderSubject, user.Subject)
				h.Set(HeaderUsername, user.Username)
				h.Set(HeaderRoles, strings.Join(user.Roles, ","))
				h.Set(HeaderManagerID, user.ManagerID)
				h.Set(HeaderRegion, user.Region)
			}
			return next(ctx, req)
		}
	}
}

// ReceiveInterceptor is the server-side counterpart for domain services: it
// reconstructs the user from gRPC metadata set by api-gateway.
//
// It deliberately does not verify a signature — see the package comment for why
// that is safe, and what enforces it (network isolation in compose, Istio
// AuthorizationPolicy in Kubernetes).
func ReceiveInterceptor(required bool) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			h := req.Header()
			subject := h.Get(HeaderSubject)
			if subject == "" {
				if required {
					return nil, connect.NewError(connect.CodeUnauthenticated,
						ErrUnauthenticated)
				}
				return next(ctx, req)
			}
			user := &User{
				Subject:   subject,
				Username:  h.Get(HeaderUsername),
				Roles:     splitRoles(h.Get(HeaderRoles)),
				ManagerID: h.Get(HeaderManagerID),
				Region:    h.Get(HeaderRegion),
			}
			return next(NewContext(ctx, user), req)
		}
	}
}

// ErrorInterceptor maps package-level sentinel errors onto Connect codes so that
// handlers can simply return them.
func ErrorInterceptor() connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			resp, err := next(ctx, req)
			if err == nil {
				return resp, nil
			}
			var connErr *connect.Error
			if errors.As(err, &connErr) {
				return nil, err
			}
			switch {
			case errors.Is(err, ErrUnauthenticated):
				return nil, connect.NewError(connect.CodeUnauthenticated, err)
			case errors.Is(err, ErrForbidden):
				return nil, connect.NewError(connect.CodePermissionDenied, err)
			default:
				return nil, err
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
