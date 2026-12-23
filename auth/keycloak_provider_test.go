package auth

import (
	"context"
	"net/http"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// KeycloakTokenProvider is a test-only client-credentials provider: its token
// endpoint is {realmURL}/protocol/openid-connect/token, so a test server needs no
// discovery document. Production uses OIDCTokenProvider with the realm as issuer.
type KeycloakTokenProvider struct {
	realmURL   string
	clientID   string
	httpClient *http.Client
	cfg        clientcredentials.Config
	cache      *providerCache
}

// NewKeycloakTokenProvider creates a KeycloakTokenProvider.
//
//   - realmURL:     Base URL of the Keycloak realm, e.g.
//     "http://keycloak:8080/realms/myrealm".
//   - clientID:     Keycloak client ID.
//   - clientSecret: Keycloak client secret.
//   - scopes:       Requested scopes. Pass nil for no explicit scopes.
//   - httpClient:   Optional custom HTTP client; pass nil for the default. A supplied client is
//     shallow-copied (never mutated): redirects are not followed and, unless it sets its own
//     Timeout, calls are bounded to DefaultDiscoveryTimeout.
func NewKeycloakTokenProvider(realmURL, clientID, clientSecret string, scopes []string, httpClient *http.Client) *KeycloakTokenProvider {
	httpClient = discoveryHTTPClient(httpClient)
	tokenURL := realmURL + "/protocol/openid-connect/token"
	p := &KeycloakTokenProvider{
		realmURL:   realmURL,
		clientID:   clientID,
		httpClient: httpClient,
		cfg: clientcredentials.Config{
			ClientID:     clientID,
			ClientSecret: clientSecret,
			TokenURL:     tokenURL,
			Scopes:       scopes,
		},
	}
	p.cache = newProviderCache(p.CacheKeyFor, p.fetch, nil)
	return p
}

// GetToken returns the cached token, or acquires one from Keycloak. The value is never logged.
func (p *KeycloakTokenProvider) GetToken(ctx context.Context, request TokenRequest) (AccessToken, error) {
	return p.cache.GetToken(ctx, request)
}

func (p *KeycloakTokenProvider) fetch(ctx context.Context, _ TokenRequest) (AccessToken, error) {
	ctx = context.WithValue(ctx, oauth2.HTTPClient, p.httpClient)
	tok, err := p.cfg.Token(ctx)
	if err != nil {
		return AccessToken{}, &ProviderUnavailableError{Cause: err}
	}
	return accessTokenFrom(tok), nil
}

// CacheKeyFor returns a deterministic key for use by DefaultTokenManager.
func (p *KeycloakTokenProvider) CacheKeyFor(request TokenRequest) CacheKey {
	return CacheKey{
		Provider: "keycloak",
		Tenant:   p.realmURL,
		ClientID: p.clientID,
		Audience: request.Audience,
		Scopes:   joinScopes(p.cfg.Scopes),
	}
}

// Invalidate drops the cached token, so the next GetToken fetches a new one. The query and ingest
// clients call it when the cluster answers 401.
func (p *KeycloakTokenProvider) Invalidate(request TokenRequest) { p.cache.Invalidate(request) }

// Close stops background refresh.
func (p *KeycloakTokenProvider) Close() error { return p.cache.Close() }

// Compile-time interface check.
var _ TokenManager = (*KeycloakTokenProvider)(nil)
