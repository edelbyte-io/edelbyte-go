package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// imdsURL is the Azure Instance Metadata Service token endpoint.
const imdsURL = "http://169.254.169.254/metadata/identity/oauth2/token"

const imdsAPIVersion = "2018-02-01"

// AzureMsiTokenProvider acquires bearer tokens via Azure Managed Identity (MSI)
// through the Instance Metadata Service (IMDS). Suitable for workloads running
// on Azure (Databricks, AKS, App Service, VMs) with a user-assigned or
// system-assigned managed identity. No credentials to manage client-side; this
// only works on an Azure-hosted workload with an identity assigned.
//
// No azidentity (or any Azure SDK) dependency is used: IMDS is a plain HTTP
// metadata endpoint, not an SDK-mediated flow.
//
// Tokens are cached and refreshed before expiry; no DefaultTokenManager is needed.
//
// Token values are never written to logs.
type AzureMsiTokenProvider struct {
	resource   string
	clientID   string
	httpClient *http.Client
	cache      *providerCache
	// baseURL defaults to imdsURL; overridable only for tests (unexported —
	// same-package test files point it at an httptest.Server).
	baseURL string
}

// AzureMsiOption configures optional AzureMsiTokenProvider behavior.
type AzureMsiOption func(*AzureMsiTokenProvider)

// WithAzureMsiHTTPClient overrides the HTTP client used to reach IMDS.
func WithAzureMsiHTTPClient(hc *http.Client) AzureMsiOption {
	return func(p *AzureMsiTokenProvider) { p.httpClient = hc }
}

// NewAzureMsiTokenProvider creates an AzureMsiTokenProvider.
//
//   - resource: target resource URI, e.g. "https://edelbyte.io".
//   - clientID: optional user-assigned managed identity client ID; pass "" for
//     system-assigned identity.
//
// A blank resource returns an *AuthError.
func NewAzureMsiTokenProvider(resource, clientID string, opts ...AzureMsiOption) (*AzureMsiTokenProvider, error) {
	if strings.TrimSpace(resource) == "" {
		return nil, &AuthError{Message: "azure msi: resource is required"}
	}
	// Clone http.DefaultTransport (rather than a bare &http.Transport{}) to keep its dial,
	// TLS handshake, and idle-connection timeouts; only Proxy is overridden — IMDS must never
	// be proxied (it would leak the managed-identity token request to whatever answers there).
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	p := &AzureMsiTokenProvider{
		resource:   resource,
		clientID:   clientID,
		httpClient: &http.Client{Transport: transport, Timeout: DefaultDiscoveryTimeout},
		baseURL:    imdsURL,
	}
	for _, opt := range opts {
		opt(p)
	}
	// Copy, not mutate: a supplied client keeps its transport but never follows a redirect.
	p.httpClient = discoveryHTTPClient(p.httpClient)
	p.cache = newProviderCache(p.CacheKeyFor, p.fetch, nil)
	return p, nil
}

type imdsTokenResponse struct {
	AccessToken string          `json:"access_token"`
	ExpiresOn   json.RawMessage `json:"expires_on"`
}

// parseExpiresOnSecs parses expires_on as either a JSON number or a numeric string (some IMDS
// variants send a number); anything else, or an unparseable value, is treated as absent
// rather than failing the whole response.
func parseExpiresOnSecs(raw json.RawMessage) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		secs, err := strconv.ParseInt(s, 10, 64)
		return secs, err == nil
	}
	var n int64
	if err := json.Unmarshal(raw, &n); err == nil {
		return n, true
	}
	return 0, false
}

// GetToken returns the cached token, or fetches one from IMDS.
func (p *AzureMsiTokenProvider) GetToken(ctx context.Context, request TokenRequest) (AccessToken, error) {
	return p.cache.GetToken(ctx, request)
}

func (p *AzureMsiTokenProvider) fetch(ctx context.Context, _ TokenRequest) (AccessToken, error) {
	q := url.Values{}
	q.Set("api-version", imdsAPIVersion)
	q.Set("resource", p.resource)
	if p.clientID != "" {
		q.Set("client_id", p.clientID)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.baseURL+"?"+q.Encode(), nil)
	if err != nil {
		return AccessToken{}, &ProviderUnavailableError{Cause: fmt.Errorf("build IMDS request: %w", err)}
	}
	req.Header.Set("Metadata", "true")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return AccessToken{}, &ProviderUnavailableError{Cause: fmt.Errorf("azure msi: request to IMDS failed: %w", err)}
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return AccessToken{}, &ProviderUnavailableError{Cause: fmt.Errorf("azure msi: read IMDS response: %w", err)}
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return AccessToken{}, &ProviderUnavailableError{
			Cause: fmt.Errorf("azure msi: IMDS returned HTTP %d: %s", resp.StatusCode, excerpt(body)),
		}
	}

	var doc imdsTokenResponse
	if err := json.Unmarshal(body, &doc); err != nil {
		return AccessToken{}, &ProviderUnavailableError{Cause: fmt.Errorf("azure msi: parse IMDS response: %w", err)}
	}
	if doc.AccessToken == "" {
		return AccessToken{}, &ProviderUnavailableError{Cause: fmt.Errorf("azure msi: response missing access_token")}
	}

	// expires_on is a Unix timestamp, usually a string but some IMDS variants send a number;
	// absent or unparseable => assumedExpiry.
	expiresAt := assumedExpiry(doc.AccessToken)
	if secs, ok := parseExpiresOnSecs(doc.ExpiresOn); ok {
		expiresAt = time.Unix(secs, 0).UTC()
	}

	return AccessToken{Token: doc.AccessToken, ExpiresAt: &expiresAt}, nil
}

// CacheKeyFor returns a deterministic key for use by DefaultTokenManager.
func (p *AzureMsiTokenProvider) CacheKeyFor(_ TokenRequest) CacheKey {
	return CacheKey{
		Provider: "azure-msi",
		ClientID: p.clientID,
		Audience: p.resource,
	}
}

// Invalidate drops the cached token, so the next GetToken fetches a new one. The query and ingest
// clients call it when the cluster answers 401.
func (p *AzureMsiTokenProvider) Invalidate(request TokenRequest) { p.cache.Invalidate(request) }

// Close stops background refresh.
func (p *AzureMsiTokenProvider) Close() error { return p.cache.Close() }

// Compile-time interface check.
var _ TokenManager = (*AzureMsiTokenProvider)(nil)
