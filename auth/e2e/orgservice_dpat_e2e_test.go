package e2e

// Both OrgService token mechanisms against a real OrgService instance: the half
// that the unit suite cannot cover.
//
// orgservice_dpat_test.go drives a loopback server and proves the client is
// self-consistent; these tests prove the request shape is one OrgService
// actually accepts. A client can be self-consistent and still wrong (a missing
// Tier-1 header, or an `aud` set to the request URL rather than the STS
// issuer), and only a real exchange shows it.
//
// Everything is configured by environment variable, so the suite runs against
// any OrgService instance. Credentials are never hardcoded, and the suite
// announces itself when unconfigured: see dpatE2EConfig.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"go.edelbyte.io/sdk/auth"
)

// Environment variables, all six required for the assertion group:
//
//	EDELBYTE_ORGSERVICE_TOKEN_URL  full token endpoint, https://<host>/v1/auth/token
//	EDELBYTE_STS_ISSUER            regional STS issuer; the assertion's aud derives from it
//	EDELBYTE_SA_SECRET             the sat_… Tier-1 secret (BOTH mechanisms need it)
//	EDELBYTE_SA_PRIVATE_KEY        path to a PKCS#8 PEM Ed25519 key, or the PEM itself
//	EDELBYTE_SA_KEY_ID             kid, verbatim as key registration returned it
//	EDELBYTE_SA_PRINCIPAL_ID       the account's prin_… Principal id
const (
	envTokenURL    = "EDELBYTE_ORGSERVICE_TOKEN_URL"
	envSTSIssuer   = "EDELBYTE_STS_ISSUER"
	envSecret      = "EDELBYTE_SA_SECRET"
	envPrivateKey  = "EDELBYTE_SA_PRIVATE_KEY"
	envKeyID       = "EDELBYTE_SA_KEY_ID"
	envPrincipalID = "EDELBYTE_SA_PRINCIPAL_ID"
)

// dpatE2EConfig is the environment and the gate that decides whether a group
// can run.
//
// One path on purpose: the variable list, the announcement and the skip live
// here, and every test delegates. A gate pinned with a helper called on
// fabricated inputs would stay green with the wiring deleted, so the lookup is
// injected instead, and the gate's own behaviour is asserted against a
// known-empty environment.
type dpatE2EConfig struct {
	lookup func(string) string

	tokenURL    string
	stsIssuer   string
	secret      string
	keyID       string
	principalID string
	privateKey  string
}

func newDpatE2EConfig(lookup func(string) string) (*dpatE2EConfig, error) {
	c := &dpatE2EConfig{lookup: lookup}
	var err error
	for _, field := range []struct {
		name string
		into *string
	}{
		{envTokenURL, &c.tokenURL},
		{envSTSIssuer, &c.stsIssuer},
		{envSecret, &c.secret},
		{envKeyID, &c.keyID},
		{envPrincipalID, &c.principalID},
	} {
		if *field.into, err = c.env(field.name); err != nil {
			return nil, err
		}
	}
	// Accepts either a path or the PEM text, so CI secrets and local key files
	// both work. Read after env() so the PEM's own newlines never go through
	// the whitespace check below.
	raw, err := c.env(envPrivateKey)
	if err != nil {
		return nil, err
	}
	switch {
	case raw == "":
	case strings.Contains(raw, "BEGIN"):
		c.privateKey = raw
	default:
		path := raw
		if strings.HasPrefix(path, "~") {
			if home, homeErr := os.UserHomeDir(); homeErr == nil {
				path = home + path[1:]
			}
		}
		if contents, readErr := os.ReadFile(path); readErr == nil {
			c.privateKey = string(contents)
		}
	}
	return c, nil
}

// env reads a variable and holds env-supplied credentials to the same rule the
// providers enforce.
//
// A value with a trailing newline — the classic file or CI-secret read — would
// otherwise reach an Authorization header in a raw probe and be quoted in full
// by the transport's rejection. The providers reject it at construction; a
// suite that bypasses them has to reject it too.
func (c *dpatE2EConfig) env(name string) (string, error) {
	value := strings.TrimSpace(c.lookup(name))
	if value == "" {
		return "", nil
	}
	for _, r := range c.lookup(name) {
		if r == '\n' || r == '\r' || r == '\t' {
			return "", fmt.Errorf("%s contains whitespace or a control character; strip it rather "+
				"than let it reach a header", name)
		}
	}
	return value, nil
}

// requireSecret announces any missing variable and skips. Returns the missing
// names so the gate's behaviour is assertable.
func (c *dpatE2EConfig) requireSecret(t *testing.T) []string {
	t.Helper()
	missing := c.missing(envTokenURL, envSecret)
	c.announce(t, "sa_secret", missing)
	if len(missing) > 0 {
		t.Skipf("unset: %s", strings.Join(missing, ", "))
	}
	return missing
}

// requireKey is requireSecret plus the assertion-only variables and the prin_
// shape check.
func (c *dpatE2EConfig) requireKey(t *testing.T) []string {
	t.Helper()
	missing := c.missing(envTokenURL, envSTSIssuer, envSecret, envPrivateKey, envKeyID, envPrincipalID)
	c.announce(t, "sa_assertion", missing)
	if len(missing) > 0 {
		t.Skipf("unset: %s", strings.Join(missing, ", "))
	}
	// Skip rather than fail: a display name here is a configuration gap, not a
	// client defect, and the provider would otherwise refuse at construction.
	if !strings.HasPrefix(c.principalID, "prin_") {
		t.Skipf("%s is not a prin_… Principal id — the assertion's iss/sub must be the id OrgService "+
			"issued at key registration, not the service account's display name", envPrincipalID)
	}
	return missing
}

func (c *dpatE2EConfig) missing(names ...string) []string {
	var out []string
	for _, name := range names {
		var value string
		switch name {
		case envTokenURL:
			value = c.tokenURL
		case envSTSIssuer:
			value = c.stsIssuer
		case envSecret:
			value = c.secret
		case envKeyID:
			value = c.keyID
		case envPrincipalID:
			value = c.principalID
		case envPrivateKey:
			value = c.privateKey
		}
		if value == "" {
			out = append(out, name)
		}
	}
	return out
}

// announce writes to stderr, not t.Log.
//
// go test only surfaces t.Log with -v or on failure, so a skipped group would
// otherwise be indistinguishable from a passing one in a build log, and a suite
// that never runs would read as coverage. stderr always shows.
func (c *dpatE2EConfig) announce(t *testing.T, group string, missing []string) {
	t.Helper()
	if len(missing) == 0 {
		return
	}
	fmt.Fprintf(os.Stderr,
		"WARNING: OrgService %s e2e NOT RUN — no OrgService was contacted. Unset: %s. "+
			"These tests are the only check that the wire shape is one OrgService accepts.\n",
		group, strings.Join(missing, ", "))
}

func loadDpatConfig(t *testing.T) *dpatE2EConfig {
	t.Helper()
	cfg, err := newDpatE2EConfig(os.Getenv)
	if err != nil {
		t.Fatalf("reading the OrgService environment: %v", err)
	}
	return cfg
}

// --- the gate's own behaviour, asserted against a known environment ---

func TestDpatE2EGateAnnouncesMissingVariables(t *testing.T) {
	empty, err := newDpatE2EConfig(func(string) string { return "" })
	if err != nil {
		t.Fatalf("an empty environment must construct: %v", err)
	}
	if got := empty.missing(envTokenURL, envSecret); len(got) != 2 {
		t.Errorf("an empty environment must report both variables missing, got %v", got)
	}
	full, err := newDpatE2EConfig(func(name string) string {
		switch name {
		case envTokenURL:
			return "https://orgservice.example.com/v1/auth/token"
		case envSecret:
			return "sat_something"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("constructing: %v", err)
	}
	if got := full.missing(envTokenURL, envSecret); len(got) != 0 {
		t.Errorf("a configured group must report nothing missing, got %v", got)
	}
	// A newline-bearing value must be refused rather than sent as a header.
	if _, err := newDpatE2EConfig(func(name string) string {
		if name == envSecret {
			return "sat_trailing\n"
		}
		return ""
	}); err == nil {
		t.Error("a secret carrying a newline must be rejected")
	}
}

// --- sa_secret ---

// The happy path, and the one test that proves the wire format is right: a real
// OrgService mints a usable access token from the secret.
func TestOrgServiceSharedSecret_RealInstance_MintsADpat(t *testing.T) {
	cfg := loadDpatConfig(t)
	cfg.requireSecret(t)

	provider, err := auth.NewOrgServiceSharedSecretTokenProvider(auth.OrgServiceSharedSecretConfig{
		Endpoint:         cfg.tokenURL,
		ServiceAccountID: cfg.accountLabel(),
		SharedSecret:     cfg.secret,
	})
	if err != nil {
		t.Fatalf("constructing: %v", err)
	}
	defer func() { _ = provider.Close() }()

	token, err := provider.GetToken(context.Background(), auth.TokenRequest{Audience: dataPlaneAudience})
	if err != nil {
		t.Fatalf("exchange against %s: %v", cfg.tokenURL, err)
	}
	if token.Token == "" {
		t.Fatal("the minted access token must not be empty")
	}
	if token.Scheme != auth.DefaultScheme {
		t.Errorf("an OrgService access token is a plain bearer token, got scheme %q", token.Scheme)
	}
	if token.ExpiresAt == nil {
		t.Fatal("the expiry must be concrete, never nil — nil means non-expiring in this SDK")
	}
	if !token.ExpiresAt.After(time.Now()) {
		t.Error("expiry must be in the future")
	}
	if token.IsExpired(time.Now()) {
		t.Error("a freshly minted access token must not read as expired")
	}
	// The SDK treats the access token as opaque; this decodes it only to prove which
	// provenance the exchange resolved. Production code never does this.
	assertProvenance(t, token.Token, "sa_secret")
}

// Classification against the real server, not a stub. A bad credential must be
// terminal: retrying it burns rate limit and never succeeds.
func TestOrgServiceSharedSecret_RealInstance_WrongSecretIsNotRetryable(t *testing.T) {
	cfg := loadDpatConfig(t)
	cfg.requireSecret(t)

	provider, err := auth.NewOrgServiceSharedSecretTokenProvider(auth.OrgServiceSharedSecretConfig{
		Endpoint:         cfg.tokenURL,
		ServiceAccountID: cfg.accountLabel(),
		SharedSecret:     "sat_definitely-not-a-real-secret",
	})
	if err != nil {
		t.Fatalf("constructing: %v", err)
	}
	defer func() { _ = provider.Close() }()

	_, err = provider.GetToken(context.Background(), auth.TokenRequest{Audience: dataPlaneAudience})
	dpatErr, ok := auth.AsDpatError(err)
	if !ok {
		t.Fatalf("expected a classified DpatError, got %v", err)
	}
	if dpatErr.Retryable() {
		t.Errorf("a bad secret must not be retried, kind was %s", dpatErr.Kind)
	}
	if dpatErr.Kind != auth.DpatCredentialRejected {
		t.Errorf("kind: got %s want %s", dpatErr.Kind, auth.DpatCredentialRejected)
	}
}

// The provider exchanges on every call by design; caching is the manager's job.
// This matters more than usual because renewal is a re-exchange — there is no
// refresh token — so a caching bug means an exchange per request.
func TestOrgServiceSharedSecret_RealInstance_OneExchangeThroughTheManager(t *testing.T) {
	cfg := loadDpatConfig(t)
	cfg.requireSecret(t)

	provider, err := auth.NewOrgServiceSharedSecretTokenProvider(auth.OrgServiceSharedSecretConfig{
		Endpoint:         cfg.tokenURL,
		ServiceAccountID: cfg.accountLabel(),
		SharedSecret:     cfg.secret,
	})
	if err != nil {
		t.Fatalf("constructing: %v", err)
	}
	manager := auth.NewDefaultTokenManager(provider, auth.NewInMemoryTokenCache())
	defer func() { _ = manager.Close() }()

	request := auth.TokenRequest{Audience: dataPlaneAudience}
	first, err := manager.GetToken(context.Background(), request)
	if err != nil {
		t.Fatalf("first exchange: %v", err)
	}
	second, err := manager.GetToken(context.Background(), request)
	if err != nil {
		t.Fatalf("second call: %v", err)
	}
	if first.Token != second.Token {
		t.Error("the second call must be served from cache")
	}
}

// --- sa_assertion ---

// The happy path for the asymmetric mechanism: the private key signs an
// assertion, the Tier-1 secret authenticates the request carrying it, and
// OrgService mints an access token stamped sa_assertion.
func TestOrgServiceAssertion_RealInstance_MintsADpat(t *testing.T) {
	cfg := loadDpatConfig(t)
	cfg.requireKey(t)

	provider := cfg.assertionProvider(t)
	defer func() { _ = provider.Close() }()

	token, err := provider.GetToken(context.Background(), auth.TokenRequest{Audience: dataPlaneAudience})
	if err != nil {
		t.Fatalf("assertion exchange against %s: %v", cfg.tokenURL, err)
	}
	if token.ExpiresAt == nil {
		t.Fatal("the expiry must be concrete")
	}
	if !token.ExpiresAt.After(time.Now()) {
		t.Error("expiry must be in the future")
	}
	assertProvenance(t, token.Token, "sa_assertion")
	assertSubject(t, token.Token, cfg.principalID)
}

// The audience rule, pinned against the real server.
//
// `aud` must be {STSIssuer}/v1/auth/token, verified against OrgService's own
// issuer — not the URL the request goes to. Getting this wrong returns the same
// opaque 401 as a bad signature, which is what made it expensive to find, so it
// earns a live assertion and not only a unit test.
//
// Expressed entirely through the public constructor: a provider configured with
// the token endpoint's own origin as its issuer must be rejected.
//
// The sibling property — that the assertion alone does not authenticate the
// request — is deliberately NOT pinned here. It needs a raw request carrying a
// validly signed assertion and no Authorization header, and Go's public surface
// offers no way to obtain that assertion without widening the API for a test.
// The Java SDK's e2e suite pins it.
func TestOrgServiceAssertion_RealInstance_WrongAudienceIsRejected(t *testing.T) {
	cfg := loadDpatConfig(t)
	cfg.requireKey(t)

	endpoint, err := url.Parse(cfg.tokenURL)
	if err != nil {
		t.Fatalf("parsing the token endpoint: %v", err)
	}
	wrongIssuer := endpoint.Scheme + "://" + endpoint.Host

	provider, err := auth.NewOrgServiceAssertionTokenProvider(auth.OrgServiceAssertionConfig{
		Endpoint:          cfg.tokenURL,
		STSIssuer:         wrongIssuer,
		ServiceAccountID:  cfg.principalID,
		RequestCredential: cfg.secret,
		Kid:               cfg.keyID,
		PrivateKeyPEM:     cfg.privateKey,
	})
	if err != nil {
		t.Fatalf("constructing with a wrong-but-valid issuer: %v", err)
	}
	defer func() { _ = provider.Close() }()

	_, err = provider.GetToken(context.Background(), auth.TokenRequest{Audience: dataPlaneAudience})
	dpatErr, ok := auth.AsDpatError(err)
	if !ok {
		t.Fatalf("a wrong audience must be a classified rejection, got %v", err)
	}
	if dpatErr.Kind != auth.DpatCredentialRejected {
		t.Errorf("kind: got %s want %s", dpatErr.Kind, auth.DpatCredentialRejected)
	}
	if dpatErr.Retryable() {
		t.Error("a wrong audience is a configuration fault, not a transient one — retrying cannot help")
	}
}

func TestOrgServiceAssertion_RealInstance_OneExchangeThroughTheManager(t *testing.T) {
	cfg := loadDpatConfig(t)
	cfg.requireKey(t)

	manager := auth.NewDefaultTokenManager(cfg.assertionProvider(t), auth.NewInMemoryTokenCache())
	defer func() { _ = manager.Close() }()

	request := auth.TokenRequest{Audience: dataPlaneAudience}
	first, err := manager.GetToken(context.Background(), request)
	if err != nil {
		t.Fatalf("first exchange: %v", err)
	}
	second, err := manager.GetToken(context.Background(), request)
	if err != nil {
		t.Fatalf("second call: %v", err)
	}
	if first.Token != second.Token {
		t.Error("the second call must be served from cache")
	}
}

// --- helpers ---

// dataPlaneAudience is not configurable, deliberately. The exchange sends no
// audience — the body is empty and OrgService mints for the authenticated
// principal — so this only reaches the SDK's cache key. An env var here would
// look like a knob that changes the minted token's aud, and it does not: the
// token always comes back with aud: edelbyte:data-plane.
const dataPlaneAudience = "edelbyte:data-plane"

// accountLabel is cache identity and a log label only; sa_secret never sends
// it. Uses the Principal id when supplied, which correlates with the sub of the
// minted access token; otherwise a placeholder, since the value is inert.
func (c *dpatE2EConfig) accountLabel() string {
	if c.principalID != "" {
		return c.principalID
	}
	return "service-account"
}

func (c *dpatE2EConfig) assertionProvider(t *testing.T) *auth.OrgServiceAssertionTokenProvider {
	t.Helper()
	provider, err := auth.NewOrgServiceAssertionTokenProvider(auth.OrgServiceAssertionConfig{
		Endpoint:          c.tokenURL,
		STSIssuer:         c.stsIssuer,
		ServiceAccountID:  c.principalID,
		RequestCredential: c.secret,
		Kid:               c.keyID,
		PrivateKeyPEM:     c.privateKey,
	})
	if err != nil {
		t.Fatalf("constructing the assertion provider: %v", err)
	}
	return provider
}

// assertProvenance decodes the access token only to check which mechanism minted it,
// and never echoes the payload.
//
// These assertions fire exactly on a regression, which is when the identity
// claims of a live access token (sub, idp_sub, idp_groups) would otherwise be written
// to CI logs — retained, and more widely readable than the credential store.
func assertProvenance(t *testing.T, dpat, want string) {
	t.Helper()
	claims := decodeDpatClaims(t, dpat)
	if got, _ := claims["dpattyp"].(string); got != want {
		t.Errorf("provenance must be %s, got %s (claims redacted; %d claims)", want, got, len(claims))
	}
}

func assertSubject(t *testing.T, dpat, want string) {
	t.Helper()
	claims := decodeDpatClaims(t, dpat)
	if got, _ := claims["sub"].(string); got != want {
		t.Errorf("the access token must name the delegated principal (subject redacted; %d claims)", len(claims))
	}
}

func decodeDpatClaims(t *testing.T, dpat string) map[string]any {
	t.Helper()
	parts := strings.Split(dpat, ".")
	if len(parts) != 3 {
		t.Fatalf("an access token should be a compact JWS, got %d segments", len(parts))
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decoding the access token claims: %v", err)
	}
	var claims map[string]any
	if err := json.Unmarshal(raw, &claims); err != nil {
		t.Fatalf("parsing the access token claims: %v", err)
	}
	return claims
}
