package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// OIDCTokenProvider acquires bearer tokens from a generic OpenID Connect provider
// using the OAuth 2.0 client-credentials grant. The provider's token endpoint is
// discovered from the standard OIDC discovery document at
// {issuerURL}/.well-known/openid-configuration.
//
// The discovered endpoint is kept for the provider's lifetime; a failed discovery is retried
// by the next call. Tokens are cached and refreshed before expiry; no DefaultTokenManager is
// needed. Token values are never written to logs.
type OIDCTokenProvider struct {
	issuerURL    string
	clientID     string
	clientSecret secret
	scopes       []string
	httpClient   *http.Client
	cache        *providerCache

	// mu guards tokenURL, which is set only by a successful discovery.
	mu       sync.Mutex
	tokenURL string
}

// NewOIDCTokenProvider creates an OIDCTokenProvider.
//
//   - issuerURL:    Base URL of the OIDC issuer (e.g. "https://idp.example.com/realms/myrealm");
//     https, or http to a loopback host only; any other URL returns an *AuthError. The
//     discovered token endpoint is held to the same rule, at discovery, before the secret is sent.
//   - clientID:     OAuth 2.0 client ID.
//   - clientSecret: OAuth 2.0 client secret.
//   - scopes:       Requested scopes. Pass nil for no explicit scopes.
//   - httpClient:   Optional custom HTTP client; pass nil for the default. A supplied client is
//     shallow-copied (never mutated): redirects are not followed and, unless it sets its own
//     Timeout, calls are bounded to DefaultDiscoveryTimeout.
func NewOIDCTokenProvider(issuerURL, clientID, clientSecret string, scopes []string, httpClient *http.Client) (*OIDCTokenProvider, error) {
	if err := oidcURLError(issuerURL, "issuerURL"); err != nil {
		return nil, err
	}
	httpClient = discoveryHTTPClient(httpClient)
	p := &OIDCTokenProvider{
		issuerURL:    issuerURL,
		clientID:     clientID,
		clientSecret: secretOf(clientSecret, "clientSecret"),
		scopes:       scopes,
		httpClient:   httpClient,
	}
	p.cache = newProviderCache(p.CacheKeyFor, p.fetch, nil)
	return p, nil
}

// GetToken returns the cached token, or acquires one via OIDC client-credentials.
func (p *OIDCTokenProvider) GetToken(ctx context.Context, request TokenRequest) (AccessToken, error) {
	return p.cache.GetToken(ctx, request)
}

func (p *OIDCTokenProvider) fetch(ctx context.Context, _ TokenRequest) (AccessToken, error) {
	tokenURL, err := p.resolveTokenURL(ctx)
	if err != nil {
		return AccessToken{}, &ProviderUnavailableError{
			Cause: fmt.Errorf("oidc discovery failed for %s: %w", p.issuerURL, err),
		}
	}

	cfg := clientcredentials.Config{
		ClientID:     p.clientID,
		ClientSecret: p.clientSecret.expose(),
		TokenURL:     tokenURL,
		Scopes:       p.scopes,
	}
	ctx = context.WithValue(ctx, oauth2.HTTPClient, p.httpClient)
	tok, err := cfg.Token(ctx)
	if err != nil {
		return AccessToken{}, &ProviderUnavailableError{Cause: err}
	}
	return accessTokenFrom(tok), nil
}

// CacheKeyFor returns a deterministic key for use by DefaultTokenManager.
func (p *OIDCTokenProvider) CacheKeyFor(request TokenRequest) CacheKey {
	return CacheKey{
		Provider: "oidc",
		Tenant:   p.issuerURL,
		ClientID: p.clientID,
		Audience: request.Audience,
		Scopes:   joinScopes(p.scopes),
	}
}

// Invalidate drops the cached token, so the next GetToken fetches a new one. The query and ingest
// clients call it when the cluster answers 401.
func (p *OIDCTokenProvider) Invalidate(request TokenRequest) { p.cache.Invalidate(request) }

// Close stops background refresh.
func (p *OIDCTokenProvider) Close() error { return p.cache.Close() }

// resolveTokenURL returns the token endpoint, discovering it until one discovery succeeds.
func (p *OIDCTokenProvider) resolveTokenURL(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.tokenURL != "" {
		return p.tokenURL, nil
	}

	tokenURL, err := discoverTokenEndpoint(ctx, p.issuerURL, p.httpClient)
	if err != nil {
		return "", err
	}
	p.tokenURL = tokenURL
	return tokenURL, nil
}

// accessTokenFrom converts an *oauth2.Token to AccessToken.
// Token value is intentionally not logged.
func accessTokenFrom(tok *oauth2.Token) AccessToken {
	// A zero Expiry means the response had no expires_in.
	exp := tok.Expiry
	if exp.IsZero() {
		exp = assumedExpiry(tok.AccessToken)
	}
	return AccessToken{Token: tok.AccessToken, ExpiresAt: &exp}
}

// discoverTokenEndpoint fetches the OIDC discovery document and returns the token_endpoint.
func discoverTokenEndpoint(ctx context.Context, issuerURL string, hc *http.Client) (string, error) {
	discURL := issuerURL + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, discURL, nil)
	if err != nil {
		return "", fmt.Errorf("build discovery request: %w", err)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", fmt.Errorf("fetch discovery document: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("discovery document returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("read discovery document: %w", err)
	}
	var doc struct {
		TokenEndpoint string `json:"token_endpoint"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return "", fmt.Errorf("parse discovery document: %w", err)
	}
	if doc.TokenEndpoint == "" {
		return "", fmt.Errorf("discovery document missing token_endpoint")
	}
	if err := oidcURLError(doc.TokenEndpoint, "token_endpoint"); err != nil {
		return "", err
	}
	return doc.TokenEndpoint, nil
}

// oidcURLError refuses a URL that would carry the client secret (Basic auth) in plaintext: https,
// or http to a loopback host only.
func oidcURLError(raw, field string) error {
	_, err := validateHTTPSURL(raw, field, true)
	var ce *DpatConfigError
	if errors.As(err, &ce) {
		return &AuthError{Message: fmt.Sprintf("oidc: %s %s", ce.Field, ce.Requirement)}
	}
	return err
}

// Compile-time interface check.
var _ TokenManager = (*OIDCTokenProvider)(nil)
