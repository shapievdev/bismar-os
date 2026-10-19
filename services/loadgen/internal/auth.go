package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	connect "connectrpc.com/connect/v2"

	"pro.bismar/aios/services/pkg/transport"
)

// KeycloakTokens obtains access tokens for the demo users with the Resource
// Owner Password Credentials grant.
//
// That grant is deprecated for real applications, and it is used here on
// purpose and only here: the load generator is not a user agent, it needs a
// token without a browser, and the realm is a local demo realm. The web app
// uses the Authorization Code flow with PKCE, as it should.
type KeycloakTokens struct {
	baseURL  string
	realm    string
	clientID string
	password string
	http     *http.Client

	mu     sync.Mutex
	cached map[string]cachedToken
}

type cachedToken struct {
	token     string
	expiresAt time.Time
}

// NewKeycloakTokens builds the token source.
func NewKeycloakTokens(baseURL, realm, clientID, demoPassword string) *KeycloakTokens {
	return &KeycloakTokens{
		baseURL:  strings.TrimRight(baseURL, "/"),
		realm:    realm,
		clientID: clientID,
		password: demoPassword,
		http:     &http.Client{Timeout: 10 * time.Second},
		cached:   make(map[string]cachedToken),
	}
}

type tokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int    `json:"expires_in"`
	Error       string `json:"error"`
	ErrorDesc   string `json:"error_description"`
}

// Token returns a cached or fresh access token for a demo user.
func (k *KeycloakTokens) Token(ctx context.Context, username string) (string, error) {
	k.mu.Lock()
	if c, ok := k.cached[username]; ok && time.Now().Before(c.expiresAt) {
		k.mu.Unlock()
		return c.token, nil
	}
	k.mu.Unlock()

	endpoint := fmt.Sprintf("%s/realms/%s/protocol/openid-connect/token", k.baseURL, k.realm)
	form := url.Values{
		"grant_type": {"password"},
		"client_id":  {k.clientID},
		"username":   {username},
		"password":   {k.password},
		"scope":      {"openid profile"},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint,
		strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("keycloak: build token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := k.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("keycloak: token request to %s: %w", endpoint, err)
	}
	defer func() { _ = resp.Body.Close() }()

	var out tokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("keycloak: decode token response: %w", err)
	}
	if resp.StatusCode != http.StatusOK || out.AccessToken == "" {
		return "", fmt.Errorf("keycloak: token request failed (%s): %s %s",
			resp.Status, out.Error, out.ErrorDesc)
	}

	// Refresh a minute early so a token never expires mid-request.
	ttl := time.Duration(out.ExpiresIn) * time.Second
	if ttl > time.Minute {
		ttl -= time.Minute
	}

	k.mu.Lock()
	k.cached[username] = cachedToken{token: out.AccessToken, expiresAt: time.Now().Add(ttl)}
	k.mu.Unlock()

	return out.AccessToken, nil
}

// authorize returns a client call context carrying the bearer token.
func (g *Generator) authorize(ctx context.Context, username string) (context.Context, error) {
	token, err := g.tokens.Token(ctx, username)
	if err != nil {
		return nil, err
	}
	callCtx, info := transport.CallContext(ctx)
	info.RequestHeader().Set("Authorization", "Bearer "+token)
	return callCtx, nil
}

// isBusinessRejection reports whether the error is an expected refusal rather
// than a platform failure. The anomaly scenarios produce these by design, and
// counting them as failures would make every run look broken.
func isBusinessRejection(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeFailedPrecondition, connect.CodeInvalidArgument,
		connect.CodePermissionDenied, connect.CodeNotFound:
		return true
	}
	var connErr *connect.Error
	return errors.As(err, &connErr) &&
		strings.Contains(strings.ToLower(connErr.Message()), "stock")
}
