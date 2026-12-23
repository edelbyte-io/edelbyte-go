package auth

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// --- sa_secret: service account with a shared secret ---

// OrgServiceSharedSecretConfig configures OrgServiceSharedSecretTokenProvider.
type OrgServiceSharedSecretConfig struct {
	// Endpoint is the OrgService token endpoint, e.g.
	// https://<host>/v1/auth/token. Must be https.
	Endpoint string
	// ServiceAccountID is used for cache identity and logs, not sent — the
	// secret alone identifies the principal to OrgService.
	ServiceAccountID string
	// SharedSecret is the sat_… secret. Never logged.
	SharedSecret string
	// HTTPClient is optional; a 10s-timeout client is used when nil. A supplied client is copied, never mutated, and never follows redirects.
	HTTPClient *http.Client
	// Logger is optional; slog.Default() is used when nil.
	Logger *slog.Logger

	// allowPlaintextLoopback is the test-only seam for the bounded plaintext
	// exception. Unexported on purpose: unreachable from the published API, so
	// no env var, system property or config file can activate it.
	allowPlaintextLoopback bool
}

// OrgServiceSharedSecretTokenProvider exchanges an OrgService service-account
// secret for an access token: the sa_secret credential provenance.
//
// The secret is the RFC 8693 Tier-1 credential: it authenticates the exchange
// request itself, and OrgService mints an access token for the resulting principal.
//
// Caches one access token per audience and re-exchanges before expiry; no
// DefaultTokenManager is needed. There is no refresh token — renewal is a re-exchange, which is why the secret must
// remain available for the process lifetime, and why revoking it takes effect
// within one token lifetime.
type OrgServiceSharedSecretTokenProvider struct {
	endpoint         *url.URL
	serviceAccountID string
	sharedSecret     secret
	httpClient       *http.Client
	log              *slog.Logger

	// Built once: CacheKeyFor runs on every request, cache hits included.
	cacheKeyProvider string
	principalLabel   string
	cache            *providerCache
}

// NewOrgServiceSharedSecretTokenProvider validates the configuration and
// returns a provider.
//
// Returns an error rather than validating lazily, unlike the sibling providers
// in this package: error class (a) requires a misconfiguration to fail before
// any network I/O. Every message
// names the field and the requirement and never echoes the value.
func NewOrgServiceSharedSecretTokenProvider(cfg OrgServiceSharedSecretConfig) (*OrgServiceSharedSecretTokenProvider, error) {
	endpoint, err := validateHTTPSURL(cfg.Endpoint, "endpoint", cfg.allowPlaintextLoopback)
	if err != nil {
		return nil, err
	}
	accountID, err := requireOpaqueValue(cfg.ServiceAccountID, "serviceAccountID")
	if err != nil {
		return nil, err
	}
	// The same rule the assertion provider applies to its Tier-1 credential,
	// not a weaker local one. Blank-only was not enough: the secret is
	// interpolated into an Authorization header, and a trailing newline — the
	// classic file or env read — makes net/http reject the header with an error
	// that quotes the whole value.
	secret, err := newDpatSecret(cfg.SharedSecret, "sharedSecret")
	if err != nil {
		return nil, err
	}

	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	// Copy, not mutate: a supplied client never follows a redirect (the bearer credential and
	// assertion would go to another host) and, without its own Timeout, gets the exchange bound.
	httpClient := discoveryHTTPClient(cfg.HTTPClient)

	p := &OrgServiceSharedSecretTokenProvider{
		endpoint:         endpoint,
		serviceAccountID: accountID,
		sharedSecret:     secret,
		httpClient:       httpClient,
		log:              log,
		// Carries a one-way fingerprint of the secret as well as the endpoint,
		// because for sa_secret the secret — not ServiceAccountID, which is
		// never sent — is what selects the principal.
		cacheKeyProvider: dpatCacheKeyPrefix("sa-secret", endpoint, secret),
		principalLabel:   "sa_secret/" + accountID,
	}
	p.cache = newProviderCache(p.CacheKeyFor, p.fetch, log)
	log.Debug("sa_secret provider configured", "endpoint", endpoint.String(), "serviceAccountID", accountID)
	return p, nil
}

// GetToken returns the cached access token, or exchanges the secret for one.
func (p *OrgServiceSharedSecretTokenProvider) GetToken(ctx context.Context, request TokenRequest) (AccessToken, error) {
	return p.cache.GetToken(ctx, request)
}

// fetch exchanges the secret for an access token. No subject token: the secret both
// authenticates the request and names the principal.
func (p *OrgServiceSharedSecretTokenProvider) fetch(ctx context.Context, _ TokenRequest) (AccessToken, error) {
	return dpatExchange(ctx, p.httpClient, p.endpoint, p.sharedSecret, secret{}, p.principalLabel, p.log)
}

// CacheKeyFor puts mechanism, endpoint and the credential fingerprint in
// Provider and the account in ClientID. No secret enters the key.
func (p *OrgServiceSharedSecretTokenProvider) CacheKeyFor(request TokenRequest) CacheKey {
	return CacheKey{
		Provider: p.cacheKeyProvider,
		Tenant:   request.Tenant,
		ClientID: p.serviceAccountID,
		Audience: request.Audience,
		Scopes:   strings.Join(request.Scopes, " "),
	}
}

// Invalidate drops the cached access token, so the next GetToken exchanges again. The query and ingest
// clients call it when the cluster answers 401.
func (p *OrgServiceSharedSecretTokenProvider) Invalidate(request TokenRequest) {
	p.cache.Invalidate(request)
}

// Close stops background refresh.
func (p *OrgServiceSharedSecretTokenProvider) Close() error { return p.cache.Close() }

// String names the account and endpoint, never the secret.
func (p *OrgServiceSharedSecretTokenProvider) String() string {
	return fmt.Sprintf("OrgServiceSharedSecretTokenProvider{Endpoint: %s, ServiceAccountID: %s}",
		p.endpoint.String(), p.serviceAccountID)
}

// --- sa_assertion: service account with an asymmetric key ---

// OrgServiceAssertionConfig configures OrgServiceAssertionTokenProvider.
//
// Named fields rather than positional arguments deliberately: four of these are
// strings and two of them are interchangeable-looking, so a positional API
// invites transposing RequestCredential and Kid — which puts a live credential
// into the JWS header (see validateKid).
type OrgServiceAssertionConfig struct {
	// Endpoint is the OrgService token endpoint. Must be https.
	Endpoint string
	// STSIssuer is the regional STS issuer: the iss of an access token this
	// instance mints. The assertion's aud is
	// {STSIssuer}/v1/auth/token, checked against OrgService's own issuer, so it
	// is NOT Endpoint: usually a different host.
	STSIssuer string
	// ServiceAccountID is the service account's prin_… Principal id; it becomes
	// the assertion's iss and sub verbatim, so a display name fails closed here.
	ServiceAccountID string
	// RequestCredential is the Tier-1 credential authenticating the exchange
	// request: the account's sat_… secret or a session token. Never logged.
	RequestCredential string
	// Kid is the key id the public key is registered under, verbatim as
	// registration returned it. Required — the verifier selects the key by it.
	Kid string
	// PrivateKeyPEM is a PKCS#8 PEM Ed25519 private key.
	PrivateKeyPEM string
	// AssertionLifetime defaults to DefaultAssertionLifetime; must not exceed
	// OrgService's 300s ceiling.
	AssertionLifetime time.Duration
	// HTTPClient is optional; a 10s-timeout client is used when nil. A supplied client is copied, never mutated, and never follows redirects.
	HTTPClient *http.Client
	// Logger is optional; slog.Default() is used when nil.
	Logger *slog.Logger

	// allowPlaintextLoopback is the test-only seam — see
	// OrgServiceSharedSecretConfig.
	allowPlaintextLoopback bool
}

// OrgServiceAssertionTokenProvider signs a short-lived Ed25519 assertion and
// exchanges it for an access token: the sa_assertion credential provenance.
//
// A delegation credential, not a bootstrap credential — so it needs TWO
// credentials. RequestCredential authenticates the HTTP request, and
// OrgService's middleware resolves it before parsing the body; the signed
// assertion rides in the body as subject_token and names the account to mint
// for. An assertion alone authenticates nothing: without the header it is never
// inspected. There is no key-only mode.
//
// Every rejection — bad kid, unregistered key, bad signature, wrong aud,
// expired, replayed jti, inactive account — returns one indistinguishable 401,
// so failures are DpatCredentialRejected and are never retried. The debug line
// emitted per exchange carries the kid, aud, iss/sub, iat and exp used, which
// is all a reader gets to work from.
type OrgServiceAssertionTokenProvider struct {
	endpoint          *url.URL
	assertionAudience string
	serviceAccountID  string
	requestCredential secret
	kid               string
	// A closure, like [secret]: as an unexported field, the key printed its
	// bytes under %#v.
	privateKey        func() ed25519.PrivateKey
	assertionLifetime time.Duration
	httpClient        *http.Client
	log               *slog.Logger

	cacheKeyProvider string
	principalLabel   string
	cache            *providerCache

	// nowFunc and newUniqueID are injectable so a test can pin the two values
	// the signing input depends on; the fixture is byte-exact.
	nowFunc     func() time.Time
	newUniqueID func() string
}

// NewOrgServiceAssertionTokenProvider validates the configuration, parses the
// key, and returns a provider. Fails before any network I/O.
func NewOrgServiceAssertionTokenProvider(cfg OrgServiceAssertionConfig) (*OrgServiceAssertionTokenProvider, error) {
	endpoint, err := validateHTTPSURL(cfg.Endpoint, "endpoint", cfg.allowPlaintextLoopback)
	if err != nil {
		return nil, err
	}
	// Always strict https, including on the loopback test path: the issuer is a
	// claim value and is never dialed, so the plaintext exception has nothing
	// to do with it.
	issuer, err := validateHTTPSURL(cfg.STSIssuer, "stsIssuer", false)
	if err != nil {
		return nil, err
	}
	accountID, err := validatePrincipalID(cfg.ServiceAccountID)
	if err != nil {
		return nil, err
	}
	credential, err := newDpatSecret(cfg.RequestCredential, "requestCredential")
	if err != nil {
		return nil, err
	}
	kid, err := validateKid(cfg.Kid, credential)
	if err != nil {
		return nil, err
	}
	key, err := parsePKCS8Ed25519(cfg.PrivateKeyPEM)
	if err != nil {
		return nil, err
	}
	lifetime := cfg.AssertionLifetime
	if lifetime == 0 {
		lifetime = DefaultAssertionLifetime
	}
	lifetime, err = validateAssertionLifetime(lifetime)
	if err != nil {
		return nil, err
	}

	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	// Copy, not mutate: a supplied client never follows a redirect (the bearer credential and
	// assertion would go to another host) and, without its own Timeout, gets the exchange bound.
	httpClient := discoveryHTTPClient(cfg.HTTPClient)

	// Derived, not caller-supplied: an aud that does not match what the
	// verifier expects is rejected as the same opaque 401 as a bad signature,
	// so the composition rule lives here once instead of in every caller.
	audience := strings.TrimRight(issuer.String(), "/") + dpatTokenExchangePath

	p := &OrgServiceAssertionTokenProvider{
		endpoint:          endpoint,
		assertionAudience: audience,
		serviceAccountID:  accountID,
		requestCredential: credential,
		kid:               kid,
		privateKey:        func() ed25519.PrivateKey { return key },
		assertionLifetime: lifetime,
		httpClient:        httpClient,
		log:               log,
		// Includes the Tier-1 credential's fingerprint and the kid, not just
		// the endpoint and account: the credential authenticates the exchange
		// and OrgService evaluates it as the actor, so two providers differing
		// only there are not interchangeable.
		cacheKeyProvider: dpatCacheKeyPrefix("sa-assertion", endpoint, credential, kid),
		principalLabel:   "sa_assertion/" + accountID,
		nowFunc:          time.Now,
		newUniqueID:      newRandomUniqueID,
	}
	p.cache = newProviderCache(p.CacheKeyFor, p.fetch, log)
	log.Debug("sa_assertion provider configured",
		"endpoint", endpoint.String(), "audience", audience, "serviceAccountID", accountID,
		"kid", kid, "assertionLifetime", lifetime)
	return p, nil
}

// GetToken returns the cached access token, or mints an assertion and exchanges it.
func (p *OrgServiceAssertionTokenProvider) GetToken(ctx context.Context, request TokenRequest) (AccessToken, error) {
	return p.cache.GetToken(ctx, request)
}

// fetch mints a fresh assertion and exchanges it. A signing failure surfaces
// as a classified DpatError, exactly like a transport failure — callers
// distinguish failures by type, never by parsing a message.
func (p *OrgServiceAssertionTokenProvider) fetch(ctx context.Context, _ TokenRequest) (AccessToken, error) {
	assertion, err := p.signAssertion()
	if err != nil {
		return AccessToken{}, err
	}
	return dpatExchange(ctx, p.httpClient, p.endpoint, p.requestCredential, assertion, p.principalLabel, p.log)
}

// signAssertion mints and signs one assertion. The unique id is fresh per call;
// reuse is a replay and is rejected even if the first attempt succeeded
// server-side.
func (p *OrgServiceAssertionTokenProvider) signAssertion() (secret, error) {
	issuedAt := p.nowFunc()
	expiry := issuedAt.Add(p.assertionLifetime)
	uniqueID := p.newUniqueID()
	signingInput := assertionSigningInput(p.kid, p.serviceAccountID, p.assertionAudience, issuedAt, expiry, uniqueID)

	// Every assertion rejection is the same opaque 401, so the claims that
	// decide it are logged: this is the only place a reader can see which kid,
	// audience and clock the attempt used. Identifiers only — never the JWS.
	p.log.Debug("assertion minted",
		"serviceAccountID", p.serviceAccountID, "kid", p.kid, "audience", p.assertionAudience,
		"jti", uniqueID, "iat", issuedAt.Unix(), "exp", expiry.Unix())

	signature := ed25519.Sign(p.privateKey(), []byte(signingInput))
	if len(signature) != ed25519.SignatureSize {
		// ed25519.Sign panics rather than returning an error, so this is
		// belt-and-braces; classified so a caller never sees a raw crypto fault.
		return secret{}, &DpatError{Kind: DpatTransient, Detail: "could not mint the subject assertion"}
	}
	// A [secret]: the assertion is a bearer credential until it expires.
	assertion := compactAssertion(signingInput, signature)
	return secret{
		reveal: func() string { return assertion },
		label:  "subjectAssertion",
		length: len(assertion),
	}, nil
}

// CacheKeyFor uses a different mechanism prefix from the shared-secret
// provider, so one account on one endpoint cannot share an entry across
// mechanisms. No key material enters the key.
func (p *OrgServiceAssertionTokenProvider) CacheKeyFor(request TokenRequest) CacheKey {
	return CacheKey{
		Provider: p.cacheKeyProvider,
		Tenant:   request.Tenant,
		ClientID: p.serviceAccountID,
		Audience: request.Audience,
		Scopes:   strings.Join(request.Scopes, " "),
	}
}

// Invalidate drops the cached access token, so the next GetToken exchanges again. The query and ingest
// clients call it when the cluster answers 401.
func (p *OrgServiceAssertionTokenProvider) Invalidate(request TokenRequest) {
	p.cache.Invalidate(request)
}

// Close stops background refresh.
func (p *OrgServiceAssertionTokenProvider) Close() error { return p.cache.Close() }

// String names the account, endpoint, audience, algorithm and kid — never key
// material and never the credential.
func (p *OrgServiceAssertionTokenProvider) String() string {
	return fmt.Sprintf(
		"OrgServiceAssertionTokenProvider{Endpoint: %s, Audience: %s, ServiceAccountID: %s, Algorithm: %s, Kid: %s}",
		p.endpoint.String(), p.assertionAudience, p.serviceAccountID, dpatAlgID, p.kid)
}

// newRandomUniqueID returns a fresh jti. Uses crypto/rand rather than a
// counter: reuse across processes is as replayable as reuse within one.
func newRandomUniqueID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand.Read does not fail on supported platforms; fall back to
		// a time-derived value rather than reusing a constant.
		return fmt.Sprintf("%d-%d", time.Now().UnixNano(), time.Now().Unix())
	}
	return hex.EncodeToString(b[:])
}

// Compile-time interface checks.
var (
	_ TokenManager = (*OrgServiceSharedSecretTokenProvider)(nil)
	_ TokenManager = (*OrgServiceAssertionTokenProvider)(nil)
)
