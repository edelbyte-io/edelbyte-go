package auth

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The OrgService token suites. The signing input is checked against
// conformance/fixtures/auth/dpat_assertion_signing_input.json.

// --- fixture loading ---

type assertionFixture struct {
	Inputs struct {
		ServiceAccountID     string `json:"serviceAccountId"`
		Kid                  string `json:"kid"`
		Audience             string `json:"audience"`
		IssuedAtEpochSeconds int64  `json:"issuedAtEpochSeconds"`
		ExpiryEpochSeconds   int64  `json:"expiryEpochSeconds"`
		Algorithm            string `json:"algorithm"`
	} `json:"inputs"`
	UniqueID             string            `json:"-"`
	ClaimNames           map[string]string `json:"claimNames"`
	SubjectTokenType     string            `json:"subjectTokenType"`
	ExpectedHeaderJSON   string            `json:"expectedHeaderJson"`
	ExpectedClaimsJSON   string            `json:"expectedClaimsJson"`
	ExpectedSigningInput string            `json:"expectedSigningInput"`
	ExpectedSignature    string            `json:"expectedSignature"`
	TestPrivateKeyPEM    string            `json:"testPrivateKeyPkcs8Pem"`
	TestPublicKeyRawB64  string            `json:"testPublicKeyRawBase64Url"`
}

func loadAssertionFixture(t *testing.T) assertionFixture {
	t.Helper()
	dir := findConformanceDir(t)
	raw, err := os.ReadFile(filepath.Join(dir, "fixtures", "auth", "dpat_assertion_signing_input.json"))
	if err != nil {
		t.Fatalf("reading the assertion fixture: %v", err)
	}
	var f assertionFixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatalf("parsing the assertion fixture: %v", err)
	}
	// uniqueId sits under inputs but is read separately so the struct above can
	// stay flat for the byte-exact comparison.
	var wrapper struct {
		Inputs struct {
			UniqueID string `json:"uniqueId"`
		} `json:"inputs"`
	}
	if err := json.Unmarshal(raw, &wrapper); err != nil {
		t.Fatalf("parsing the fixture's uniqueId: %v", err)
	}
	f.UniqueID = wrapper.Inputs.UniqueID
	return f
}

// quietLogger enables every level — so the debug statements under test actually
// execute — while discarding the output. Tests that assert on log content build
// their own handler over a strings.Builder.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// --- DPAT-12: the byte-exact cross-SDK parity artifact ---

func TestAssertionSigningInputMatchesFixtureByteForByte(t *testing.T) {
	f := loadAssertionFixture(t)
	if f.Inputs.Algorithm != dpatAlgID {
		t.Fatalf("fixture pins algorithm %q, this SDK emits %q", f.Inputs.Algorithm, dpatAlgID)
	}

	got := assertionSigningInput(
		f.Inputs.Kid,
		f.Inputs.ServiceAccountID,
		f.Inputs.Audience,
		time.Unix(f.Inputs.IssuedAtEpochSeconds, 0),
		time.Unix(f.Inputs.ExpiryEpochSeconds, 0),
		f.UniqueID,
	)
	if got != f.ExpectedSigningInput {
		t.Fatalf("signing input must match the shared fixture byte for byte\n got: %s\nwant: %s",
			got, f.ExpectedSigningInput)
	}

	// And the decoded halves, so a failure says which document drifted.
	parts := strings.Split(got, ".")
	if len(parts) != 2 {
		t.Fatalf("signing input must be two base64url segments, got %d", len(parts))
	}
	header, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("decoding the header: %v", err)
	}
	claims, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decoding the claims: %v", err)
	}
	if string(header) != f.ExpectedHeaderJSON {
		t.Errorf("header JSON\n got: %s\nwant: %s", header, f.ExpectedHeaderJSON)
	}
	if string(claims) != f.ExpectedClaimsJSON {
		t.Errorf("claims JSON\n got: %s\nwant: %s", claims, f.ExpectedClaimsJSON)
	}
	if strings.Contains(string(header), `"typ"`) {
		t.Error("the confirmed header carries no typ field")
	}
	// DPAT-13: claim names come from the declared mapping, not from hardcoded
	// strings at use sites.
	for _, name := range f.ClaimNames {
		if !strings.Contains(string(claims), `"`+name+`":`) {
			t.Errorf("claim %q missing from %s", name, claims)
		}
	}
	if f.SubjectTokenType != subjectTokenType {
		t.Errorf("subject token type: fixture pins %q, SDK sends %q", f.SubjectTokenType, subjectTokenType)
	}
}

func TestAssertionSignatureReproducesTheFixture(t *testing.T) {
	f := loadAssertionFixture(t)
	key, err := parsePKCS8Ed25519(f.TestPrivateKeyPEM)
	if err != nil {
		t.Fatalf("parsing the fixture key: %v", err)
	}
	// Ed25519 is deterministic (RFC 8032), so the signature must match exactly.
	signature := ed25519.Sign(key, []byte(f.ExpectedSigningInput))
	if got := base64.RawURLEncoding.EncodeToString(signature); got != f.ExpectedSignature {
		t.Fatalf("signature\n got: %s\nwant: %s", got, f.ExpectedSignature)
	}
	// And it verifies under the fixture's raw public key, which is also the
	// form OrgService registration expects.
	rawPub, err := base64.RawURLEncoding.DecodeString(f.TestPublicKeyRawB64)
	if err != nil {
		t.Fatalf("decoding the raw public key: %v", err)
	}
	if len(rawPub) != ed25519.PublicKeySize {
		t.Fatalf("OrgService rejects anything but a %d-byte Ed25519 key, fixture has %d",
			ed25519.PublicKeySize, len(rawPub))
	}
	if !ed25519.Verify(ed25519.PublicKey(rawPub), []byte(f.ExpectedSigningInput), signature) {
		t.Fatal("the pinned signature must verify against the pinned public key")
	}
}

// --- DPAT-1 / configRejects: fail closed at construction, before any I/O ---

func TestSharedSecretConfigRejects(t *testing.T) {
	valid := OrgServiceSharedSecretConfig{
		Endpoint:         "https://orgservice.example.com/v1/auth/token",
		ServiceAccountID: "svc-a",
		SharedSecret:     "sat_s3cret",
	}
	cases := []struct {
		name   string
		mutate func(*OrgServiceSharedSecretConfig)
	}{
		{"plaintext endpoint", func(c *OrgServiceSharedSecretConfig) { c.Endpoint = "http://orgservice.example.com/t" }},
		{"blank endpoint", func(c *OrgServiceSharedSecretConfig) { c.Endpoint = "" }},
		{"relative endpoint", func(c *OrgServiceSharedSecretConfig) { c.Endpoint = "/v1/auth/token" }},
		{"credentials in the endpoint URL", func(c *OrgServiceSharedSecretConfig) {
			c.Endpoint = "https://svc:sat_s3cret@orgservice.example.com/t"
		}},
		{"blank account id", func(c *OrgServiceSharedSecretConfig) { c.ServiceAccountID = "" }},
		{"whitespace in account id", func(c *OrgServiceSharedSecretConfig) { c.ServiceAccountID = "svc ingest" }},
		{"missing secret", func(c *OrgServiceSharedSecretConfig) { c.SharedSecret = "" }},
		{"secret with a trailing newline", func(c *OrgServiceSharedSecretConfig) { c.SharedSecret = "sat_s3cret\n" }},
		{"secret with a trailing carriage return", func(c *OrgServiceSharedSecretConfig) { c.SharedSecret = "sat_s3cret\r" }},
		{"secret with a tab", func(c *OrgServiceSharedSecretConfig) { c.SharedSecret = "sat_s3cret\t" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			p, err := NewOrgServiceSharedSecretTokenProvider(cfg)
			if err == nil {
				_ = p.Close()
				t.Fatal("expected construction to fail closed")
			}
			assertNoCredentialInMessage(t, err.Error())
		})
	}
}

func TestSharedSecretAcceptsValidConfig(t *testing.T) {
	p, err := NewOrgServiceSharedSecretTokenProvider(OrgServiceSharedSecretConfig{
		Endpoint:         "https://orgservice.example.com/v1/auth/token",
		ServiceAccountID: "svc-a",
		SharedSecret:     "sat_s3cret",
		Logger:           quietLogger(),
	})
	if err != nil {
		t.Fatalf("valid config must construct: %v", err)
	}
	defer func() { _ = p.Close() }()
}

// --- DPAT-20: the kid rules, both halves ---

func TestAssertionKidRejects(t *testing.T) {
	f := loadAssertionFixture(t)
	valid := OrgServiceAssertionConfig{
		Endpoint:          "https://orgservice.example.com/v1/auth/token",
		STSIssuer:         "https://sts.svc.example.cloud/auth/aws/eu-central-1",
		ServiceAccountID:  "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60",
		RequestCredential: "sat_tier1",
		Kid:               "key_1",
		PrivateKeyPEM:     f.TestPrivateKeyPEM,
		Logger:            quietLogger(),
	}
	sessionToken := "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJodW1hbiJ9.c2lnbmF0dXJl"
	cases := []struct {
		name   string
		mutate func(*OrgServiceAssertionConfig)
	}{
		// A sat_ secret satisfies the identifier charset, so only the prefix
		// check catches this transposition.
		{"kid is a sat_ secret", func(c *OrgServiceAssertionConfig) { c.Kid = "sat_a-real-looking-secret" }},
		// A session token has no sat_ prefix and does not equal the kid, so
		// only the positive rule catches this one.
		{"kid is a session token", func(c *OrgServiceAssertionConfig) {
			c.RequestCredential = sessionToken
			c.Kid = strings.ReplaceAll(sessionToken, ".", "_") + ".a.b"
		}},
		{"kid equals the request credential", func(c *OrgServiceAssertionConfig) { c.Kid = c.RequestCredential }},
		{"kid is over-long", func(c *OrgServiceAssertionConfig) { c.Kid = strings.Repeat("k", 200) }},
		{"kid carries credential punctuation", func(c *OrgServiceAssertionConfig) { c.Kid = "abc/def+ghi=" }},
		{"kid is blank", func(c *OrgServiceAssertionConfig) { c.Kid = "" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			if _, err := NewOrgServiceAssertionTokenProvider(cfg); err == nil {
				t.Fatal("expected the kid to be rejected at construction")
			} else {
				assertNoCredentialInMessage(t, err.Error())
			}
		})
	}

	// A real OrgService kid still works: base64url(SHA-256(pubkey)), 43 chars.
	cfg := valid
	cfg.Kid = "vU4C9DhTxFygipyiy-OZRFhh9JJ9ELCGHM4zxvL9RkU"
	if _, err := NewOrgServiceAssertionTokenProvider(cfg); err != nil {
		t.Fatalf("a registered-shape kid must be accepted: %v", err)
	}
}

func TestAssertionConfigRejects(t *testing.T) {
	f := loadAssertionFixture(t)
	valid := OrgServiceAssertionConfig{
		Endpoint:          "https://orgservice.example.com/v1/auth/token",
		STSIssuer:         "https://sts.svc.example.cloud/auth/aws/eu-central-1",
		ServiceAccountID:  "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60",
		RequestCredential: "sat_tier1",
		Kid:               "key_1",
		PrivateKeyPEM:     f.TestPrivateKeyPEM,
		Logger:            quietLogger(),
	}
	cases := []struct {
		name   string
		mutate func(*OrgServiceAssertionConfig)
	}{
		{"plaintext STS issuer", func(c *OrgServiceAssertionConfig) {
			c.STSIssuer = "http://sts.svc.example.cloud/auth/aws/eu-central-1"
		}},
		{"missing STS issuer", func(c *OrgServiceAssertionConfig) { c.STSIssuer = "" }},
		{"account id is not a prin_ Principal id", func(c *OrgServiceAssertionConfig) { c.ServiceAccountID = "svc-a" }},
		{"missing request credential", func(c *OrgServiceAssertionConfig) { c.RequestCredential = "" }},
		{"request credential with a newline", func(c *OrgServiceAssertionConfig) { c.RequestCredential = "sat_x\n" }},
		{"malformed private key", func(c *OrgServiceAssertionConfig) {
			c.PrivateKeyPEM = "-----BEGIN PRIVATE KEY-----\nnot-a-key\n-----END PRIVATE KEY-----\n"
		}},
		{"blank private key", func(c *OrgServiceAssertionConfig) { c.PrivateKeyPEM = "" }},
		{"negative assertion lifetime", func(c *OrgServiceAssertionConfig) { c.AssertionLifetime = -time.Second }},
		{"assertion lifetime above the 300s ceiling", func(c *OrgServiceAssertionConfig) {
			c.AssertionLifetime = 301 * time.Second
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			if _, err := NewOrgServiceAssertionTokenProvider(cfg); err == nil {
				t.Fatal("expected construction to fail closed")
			} else {
				assertNoCredentialInMessage(t, err.Error())
			}
		})
	}
}

// --- DPAT-17: validators never echo their input ---

func TestValidatorMessagesNeverEchoTheValue(t *testing.T) {
	const canary = "sat_CANARY_SECRET_ffffffff"
	// Each of these fails on a DIFFERENT path inside validateHTTPSURL, and the
	// parse-failure and missing-host paths run before the userinfo check unless
	// that check is textual — which is the defect this pins.
	urls := []string{
		"https://svc:" + canary + "@orgservice.example.com/v1/auth/token",
		"https://svc:" + canary + " x@host/t",
		"https://svc:" + canary + "|x@host/t",
		"https://svc:" + canary + "@/t",
		"//svc:" + canary + "@host/t",
	}
	// These are refused without the text check too, so pin that it is the check that refuses them.
	for _, raw := range []string{
		"https:/svc:" + canary + "@host/t",
		"https:\\/svc:" + canary + "@host/t",
		"https:\t//svc:" + canary + "@host/t",
	} {
		_, err := validateHTTPSURL(raw, "endpoint", false)
		var ce *DpatConfigError
		if !errors.As(err, &ce) || ce.Requirement != "must not embed credentials in the URL" {
			t.Errorf("%q: err = %v, want the embedded-credentials refusal", raw, err)
		}
	}
	for _, raw := range urls {
		_, err := validateHTTPSURL(raw, "endpoint", false)
		if err == nil {
			t.Fatalf("expected %q to be rejected", raw)
		}
		if strings.Contains(err.Error(), "CANARY") {
			t.Fatalf("the credential leaked into a validator message: %s", err.Error())
		}
	}
	// The principal-id validator must not echo either — a transposed secret
	// lands there just as easily.
	if _, err := validatePrincipalID(canary); err == nil {
		t.Fatal("expected a non-prin_ id to be rejected")
	} else if strings.Contains(err.Error(), "CANARY") {
		t.Fatalf("the credential leaked into the principal-id message: %s", err.Error())
	}
}

// --- DPAT-16: the token type must not render the token ---

// DPAT-16 requirement trace. The binding pin is access_token_rendering_test.go;
// the String/%v/%+v enumeration here is what let the leak through.
func TestAccessTokenStringDoesNotRenderTheToken(t *testing.T) {
	expiry := time.Unix(1767225600, 0)
	tok := AccessToken{Token: "CANARY_DPAT_abcdef", Scheme: DefaultScheme, ExpiresAt: &expiry}
	for _, rendered := range []string{
		tok.String(),
		fmt.Sprintf("%v", tok),
		fmt.Sprintf("%+v", tok),
	} {
		if strings.Contains(rendered, "CANARY_DPAT") {
			t.Fatalf("the token must never appear in a default rendering, got: %s", rendered)
		}
	}
	// Still useful for debugging.
	if !strings.Contains(tok.String(), "TokenLen: 18") {
		t.Errorf("the rendering should carry the length, got: %s", tok.String())
	}
}

// --- DPAT-19: the cache key is bound to the credential, for both mechanisms ---

func TestCacheKeyIsBoundToTheCredential(t *testing.T) {
	f := loadAssertionFixture(t)
	secretKey := func(secret, label string) CacheKey {
		p, err := NewOrgServiceSharedSecretTokenProvider(OrgServiceSharedSecretConfig{
			Endpoint:         "https://orgservice.example.com/token",
			ServiceAccountID: label,
			SharedSecret:     secret,
			Logger:           quietLogger(),
		})
		if err != nil {
			t.Fatalf("constructing: %v", err)
		}
		return p.CacheKeyFor(TokenRequest{Audience: "edelbyte:data-plane"})
	}
	// sa_secret sends no account id: the secret alone selects the principal
	// server-side, so a key built from the label would serve one principal the
	// other's access token.
	if secretKey("sat_first", "shared-label") == secretKey("sat_second", "shared-label") {
		t.Error("same endpoint and label, different secret must not collide")
	}
	// Two independently constructed providers, not one expression doubled: this
	// would catch a per-instance salt in the fingerprint.
	firstSecret := secretKey("sat_same", "svc-a")
	secondSecret := secretKey("sat_same", "svc-a")
	if firstSecret != secondSecret {
		t.Error("identical configuration must hit the same entry")
	}

	assertionKey := func(credential, kid string) CacheKey {
		p, err := NewOrgServiceAssertionTokenProvider(OrgServiceAssertionConfig{
			Endpoint:          "https://orgservice.example.com/token",
			STSIssuer:         "https://sts.svc.example.cloud/auth/aws/eu-central-1",
			ServiceAccountID:  "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60",
			RequestCredential: credential,
			Kid:               kid,
			PrivateKeyPEM:     f.TestPrivateKeyPEM,
			Logger:            quietLogger(),
		})
		if err != nil {
			t.Fatalf("constructing: %v", err)
		}
		return p.CacheKeyFor(TokenRequest{Audience: "edelbyte:data-plane"})
	}
	// The Tier-1 credential authenticates the exchange and OrgService evaluates
	// it as the actor, so two providers differing only there are not
	// interchangeable — a revoked one would keep being served the valid one's
	// entry.
	if assertionKey("sat_first", "key_1") == assertionKey("sat_second", "key_1") {
		t.Error("different Tier-1 credential must not collide")
	}
	if assertionKey("sat_same", "key_1") == assertionKey("sat_same", "key_2") {
		t.Error("a different registered key mints against a different credential")
	}
	firstAssertion := assertionKey("sat_same", "key_1")
	secondAssertion := assertionKey("sat_same", "key_1")
	if firstAssertion != secondAssertion {
		t.Error("identical configuration must hit the same entry")
	}

	// And the two mechanisms never share an entry for one account/endpoint.
	if secretKey("sat_same", "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60") == assertionKey("sat_same", "key_1") {
		t.Error("same account and endpoint, different mechanism must differ")
	}

	// No cache key may carry the raw credential.
	key := assertionKey("sat_CANARY_ffffffff", "key_1")
	if strings.Contains(key.Provider+key.ClientID, "CANARY") {
		t.Errorf("cache keys are printed and compared; keep credentials out: %+v", key)
	}
}

func TestCacheKeyNormalizesEndpointAndKeepsTheQuery(t *testing.T) {
	key := func(endpoint string) CacheKey {
		p, err := NewOrgServiceSharedSecretTokenProvider(OrgServiceSharedSecretConfig{
			Endpoint: endpoint, ServiceAccountID: "svc-a", SharedSecret: "sat_s3cret", Logger: quietLogger(),
		})
		if err != nil {
			t.Fatalf("constructing %q: %v", endpoint, err)
		}
		return p.CacheKeyFor(TokenRequest{})
	}
	if key("https://OrgService.Example.com:443/token") != key("https://orgservice.example.com/token") {
		t.Error("host case and the default port must normalize to one entry")
	}
	// The query is sent to the server, so it can select a different token.
	if key("https://orgservice.example.com/token?v=1") == key("https://orgservice.example.com/token?v=2") {
		t.Error("the query must reach the cache key")
	}
}

// --- the wire shape, over a loopback server ---

func TestSharedSecretExchangeSendsTheCredentialAsBearerWithAnEmptyBody(t *testing.T) {
	var gotAuth, gotBody, gotContentType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotContentType = r.Header.Get("Content-Type")
		buf := make([]byte, 2048)
		n, _ := r.Body.Read(buf)
		gotBody = string(buf[:n])
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"opaque.dpat.value","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()

	p := loopbackSecretProvider(t, srv.URL, "sat_s3cret")
	tok, err := p.GetToken(context.Background(), TokenRequest{Audience: "edelbyte:data-plane"})
	if err != nil {
		t.Fatalf("exchange: %v", err)
	}
	if tok.Token != "opaque.dpat.value" {
		t.Errorf("token: got %q", tok.Token)
	}
	if tok.ExpiresAt == nil {
		t.Error("expiresAt must be concrete, never nil — nil means non-expiring in this SDK")
	}
	if gotAuth != "Bearer sat_s3cret" {
		t.Errorf("the Tier-1 credential must authenticate the request, got %q", gotAuth)
	}
	if strings.TrimSpace(gotBody) != "{}" {
		t.Errorf("sa_secret sends an empty body, got %q", gotBody)
	}
	if gotContentType != "application/json" {
		t.Errorf("content type: got %q", gotContentType)
	}
}

func TestAssertionExchangeSendsBothCredentials(t *testing.T) {
	f := loadAssertionFixture(t)
	var gotAuth string
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&body)
		_, _ = w.Write([]byte(`{"access_token":"opaque","expires_in":3600}`))
	}))
	defer srv.Close()

	p := loopbackAssertionProvider(t, srv.URL, f.TestPrivateKeyPEM, "sat_tier1", 0)
	if _, err := p.GetToken(context.Background(), TokenRequest{}); err != nil {
		t.Fatalf("exchange: %v", err)
	}
	// The assertion delegates; the Tier-1 credential still authenticates.
	if gotAuth != "Bearer sat_tier1" {
		t.Errorf("the Tier-1 header is required, got %q", gotAuth)
	}
	if body["subject_token_type"] != subjectTokenType {
		t.Errorf("subject_token_type: got %v", body["subject_token_type"])
	}
	assertion, _ := body["subject_token"].(string)
	if len(strings.Split(assertion, ".")) != 3 {
		t.Errorf("subject_token must be a compact JWS, got %q", assertion)
	}
	// The audience is the STS issuer's token path, not the request URL.
	claims := decodeClaims(t, assertion)
	wantAud := "https://sts.svc.example.cloud/auth/aws/eu-central-1" + dpatTokenExchangePath
	if claims["aud"] != wantAud {
		t.Errorf("aud must be issuer-derived, got %v want %v", claims["aud"], wantAud)
	}
	if claims["iss"] != claims["sub"] {
		t.Errorf("iss must equal sub (self-issued), got %v / %v", claims["iss"], claims["sub"])
	}
}

// DPAT-14: a fresh unique id per exchange — reuse is a replay.
func TestAssertionUniqueIDIsFreshPerExchange(t *testing.T) {
	f := loadAssertionFixture(t)
	var ids []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		assertion, _ := body["subject_token"].(string)
		ids = append(ids, decodeClaims(t, assertion)["jti"].(string))
		_, _ = w.Write([]byte(`{"access_token":"opaque","expires_in":3600}`))
	}))
	defer srv.Close()

	p := loopbackAssertionProvider(t, srv.URL, f.TestPrivateKeyPEM, "sat_tier1", 0)
	for range 2 {
		if _, err := p.GetToken(context.Background(), TokenRequest{}); err != nil {
			t.Fatalf("exchange: %v", err)
		}
		p.Invalidate(TokenRequest{}) // the token is cached: force the next exchange
	}
	if len(ids) != 2 || ids[0] == ids[1] {
		t.Errorf("a reused unique id makes the assertion replayable, got %v", ids)
	}
}

// DPAT-17 companion: a caller-supplied lifetime must reach the wire, not just
// pass construction.
func TestAssertionLifetimeReachesTheWire(t *testing.T) {
	f := loadAssertionFixture(t)
	var claims map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		claims = decodeClaims(t, body["subject_token"].(string))
		_, _ = w.Write([]byte(`{"access_token":"opaque","expires_in":3600}`))
	}))
	defer srv.Close()

	p := loopbackAssertionProvider(t, srv.URL, f.TestPrivateKeyPEM, "sat_tier1", 60*time.Second)
	if _, err := p.GetToken(context.Background(), TokenRequest{}); err != nil {
		t.Fatalf("exchange: %v", err)
	}
	iat, exp := int64(claims["iat"].(float64)), int64(claims["exp"].(float64))
	if exp-iat != 60 {
		t.Errorf("exp - iat must reflect the configured lifetime, got %ds", exp-iat)
	}
}

// --- expiry and response validation ---

func TestExpiryAndResponseValidation(t *testing.T) {
	cases := []struct {
		name string
		body string
		want DpatErrorKind
	}{
		{"no lifetime", `{"access_token":"opaque"}`, DpatMalformedResponse},
		{"blank token", `{"access_token":"","expires_in":3600}`, DpatMalformedResponse},
		{"not an object", `["nope"]`, DpatMalformedResponse},
		{"already expired", `{"access_token":"opaque","expires_in":-1}`, DpatMalformedResponse},
		{"inside the refresh skew", `{"access_token":"opaque","expires_in":60}`, DpatMalformedResponse},
		// DPAT-22: above the ceiling, and large enough to overflow the arithmetic.
		{"implausible lifetime", `{"access_token":"opaque","expires_in":315360000000}`, DpatMalformedResponse},
		{"overflowing lifetime", `{"access_token":"opaque","expires_in":9223372036854775807}`, DpatMalformedResponse},
		// DPAT-21: presence tested separately from parse success.
		{"token_type numeric", `{"access_token":"opaque","token_type":1,"expires_in":3600}`, DpatMalformedResponse},
		{"token_type null", `{"access_token":"opaque","token_type":null,"expires_in":3600}`, DpatMalformedResponse},
		{"token_type array", `{"access_token":"opaque","token_type":["DPoP"],"expires_in":3600}`, DpatMalformedResponse},
		{"token_type DPoP", `{"access_token":"opaque","token_type":"DPoP","expires_in":3600}`, DpatMalformedResponse},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			_, err := loopbackSecretProvider(t, srv.URL, "sat_s3cret").GetToken(context.Background(), TokenRequest{})
			dpat, ok := AsDpatError(err)
			if !ok {
				t.Fatalf("expected a classified DpatError, got %v", err)
			}
			if dpat.Kind != tc.want {
				t.Errorf("kind: got %s want %s", dpat.Kind, tc.want)
			}
			if dpat.Retryable() {
				t.Error("an unusable response must not be retried (classDMustNotBeRetried)")
			}
		})
	}
}

func TestTokenTypeBearerIsAcceptedInAnyCasingAndAbsenceIsFine(t *testing.T) {
	for _, body := range []string{
		`{"access_token":"opaque","token_type":"Bearer","expires_in":3600}`,
		`{"access_token":"opaque","token_type":"bearer","expires_in":3600}`,
		`{"access_token":"opaque","expires_in":3600}`,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(body))
		}))
		_, err := loopbackSecretProvider(t, srv.URL, "sat_s3cret").GetToken(context.Background(), TokenRequest{})
		srv.Close()
		if err != nil {
			t.Errorf("body %s must be accepted: %v", body, err)
		}
	}
}

func TestAHostileTokenTypeCannotForgeLogRecords(t *testing.T) {
	forged := "DPoP\n2026-01-01 ERROR forged-by-response " + strings.Repeat("A", 500)
	payload, _ := json.Marshal(map[string]any{"access_token": "opaque", "token_type": forged, "expires_in": 3600})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer srv.Close()
	_, err := loopbackSecretProvider(t, srv.URL, "sat_s3cret").GetToken(context.Background(), TokenRequest{})
	if err == nil {
		t.Fatal("expected the non-Bearer type to be refused")
	}
	if strings.Contains(err.Error(), "\n") {
		t.Error("a newline from the server must not reach a log line")
	}
	if strings.Contains(err.Error(), "forged-by-response") {
		t.Error("the echo must be truncated well before this")
	}
}

// --- error classification ---

func TestStatusClassification(t *testing.T) {
	cases := []struct {
		status    int
		want      DpatErrorKind
		retryable bool
	}{
		{http.StatusUnauthorized, DpatCredentialRejected, false},
		{http.StatusForbidden, DpatCredentialRejected, false},
		{http.StatusBadRequest, DpatCredentialRejected, false},
		{http.StatusTooManyRequests, DpatTransient, true},
		{http.StatusInternalServerError, DpatTransient, true},
		{http.StatusServiceUnavailable, DpatTransient, true},
		{http.StatusBadGateway, DpatTransient, true},
	}
	for _, tc := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(`{"error":"nope"}`))
		}))
		_, err := loopbackSecretProvider(t, srv.URL, "sat_s3cret").GetToken(context.Background(), TokenRequest{})
		srv.Close()
		dpat, ok := AsDpatError(err)
		if !ok {
			t.Fatalf("HTTP %d: expected a classified DpatError, got %v", tc.status, err)
		}
		if dpat.Kind != tc.want || dpat.Retryable() != tc.retryable {
			t.Errorf("HTTP %d: got kind=%s retryable=%v, want kind=%s retryable=%v",
				tc.status, dpat.Kind, dpat.Retryable(), tc.want, tc.retryable)
		}
		if dpat.StatusCode != tc.status {
			t.Errorf("HTTP %d: status not surfaced, got %d", tc.status, dpat.StatusCode)
		}
	}
}

func TestRetryAfterIsSurfacedAndUnparseableFormsAreIgnored(t *testing.T) {
	cases := []struct {
		header string
		want   *time.Duration
	}{
		{"42", durationPtr(42 * time.Second)},
		{"Wed, 21 Oct 2026 07:28:00 GMT", nil},
		{"-5", nil},
		{"4.2", nil},
		{"soon", nil},
		{"", nil},
	}
	for _, tc := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc.header != "" {
				w.Header().Set("Retry-After", tc.header)
			}
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		_, err := loopbackSecretProvider(t, srv.URL, "sat_s3cret").GetToken(context.Background(), TokenRequest{})
		srv.Close()
		dpat, _ := AsDpatError(err)
		switch {
		case tc.want == nil && dpat.RetryAfter != nil:
			t.Errorf("Retry-After %q must not produce a wait hint, got %v", tc.header, *dpat.RetryAfter)
		case tc.want != nil && (dpat.RetryAfter == nil || *dpat.RetryAfter != *tc.want):
			t.Errorf("Retry-After %q: got %v want %v", tc.header, dpat.RetryAfter, *tc.want)
		}
	}
}

func TestUnreachableEndpointIsTransientAndLeaksNoCredential(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close() // nothing is listening now

	const canary = "sat_CANARY_SECRET_ffffffff"
	_, err := loopbackSecretProvider(t, url, canary).GetToken(context.Background(), TokenRequest{})
	dpat, ok := AsDpatError(err)
	if !ok {
		t.Fatalf("expected a classified DpatError, got %v", err)
	}
	if dpat.Kind != DpatTransient || !dpat.Retryable() {
		t.Errorf("an unreachable endpoint is retryable (class b), got %s", dpat.Kind)
	}
	// DPAT-18: neither the message nor the wrapped cause may carry the
	// credential — a transport error's own text can quote the request.
	assertNoCredentialInMessage(t, err.Error())
	if dpat.Cause != nil {
		assertNoCredentialInMessage(t, dpat.Cause.Error())
	}
}

// --- DPAT-24: the loopback seam is unreachable from the published API ---

func TestPlaintextLoopbackExceptionIsRejectedForNonLoopbackAndNonHTTP(t *testing.T) {
	rejected := []string{
		"http://orgservice.example.com/token",
		"http://127.0.0.1.evil.example.com/token",
		"http://localhost.evil.example.com/token",
		"http://127.1/token",
		"http://0.0.0.0/token",
		// The exception relaxes the scheme to http only.
		"ftp://127.0.0.1:8080/token",
		"gopher://localhost/token",
	}
	for _, raw := range rejected {
		if _, err := validateHTTPSURL(raw, "endpoint", true); err == nil {
			t.Errorf("%q must be rejected even with the exception active", raw)
		}
	}
	for _, raw := range []string{"http://127.0.0.1:8080/token", "http://localhost:8080/token"} {
		if _, err := validateHTTPSURL(raw, "endpoint", true); err != nil {
			t.Errorf("%q must be accepted with the exception active: %v", raw, err)
		}
	}
	// And never without it.
	if _, err := validateHTTPSURL("http://127.0.0.1:8080/token", "endpoint", false); err == nil {
		t.Error("plaintext loopback must be rejected when the exception is inactive")
	}
}

// --- redaction, across every surface ---

func TestNoCredentialReachesTheLogAtDebugLevel(t *testing.T) {
	f := loadAssertionFixture(t)
	const secretCanary = "sat_CANARY_SHARED_SECRET_ffffffff"
	const dpatCanary = "CANARY_DPAT_VALUE_abcdefghij"
	keyMaterial := strings.Split(f.TestPrivateKeyPEM, "\n")[1]

	for _, mechanism := range []string{"sa_secret", "sa_assertion"} {
		for _, status := range []int{http.StatusOK, http.StatusUnauthorized} {
			var captured strings.Builder
			log := slog.New(slog.NewTextHandler(&captured, &slog.HandlerOptions{Level: slog.LevelDebug}))

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(`{"access_token":"` + dpatCanary + `","expires_in":3600}`))
			}))

			var err error
			var tok AccessToken
			if mechanism == "sa_secret" {
				cfg := OrgServiceSharedSecretConfig{
					Endpoint: srv.URL, ServiceAccountID: "svc-a", SharedSecret: secretCanary,
					Logger: log, allowPlaintextLoopback: true,
				}
				p, cErr := NewOrgServiceSharedSecretTokenProvider(cfg)
				if cErr != nil {
					t.Fatalf("constructing: %v", cErr)
				}
				tok, err = p.GetToken(context.Background(), TokenRequest{})
			} else {
				cfg := OrgServiceAssertionConfig{
					Endpoint:          srv.URL,
					STSIssuer:         "https://sts.svc.example.cloud/auth/aws/eu-central-1",
					ServiceAccountID:  "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60",
					RequestCredential: secretCanary,
					Kid:               "key_1",
					PrivateKeyPEM:     f.TestPrivateKeyPEM,
					Logger:            log, allowPlaintextLoopback: true,
				}
				p, cErr := NewOrgServiceAssertionTokenProvider(cfg)
				if cErr != nil {
					t.Fatalf("constructing: %v", cErr)
				}
				tok, err = p.GetToken(context.Background(), TokenRequest{})
			}
			srv.Close()

			logged := captured.String()
			if logged == "" {
				t.Fatalf("%s/%d: nothing was logged — the debug statements under test never ran",
					mechanism, status)
			}
			for _, canary := range []struct{ label, value string }{
				{"the Tier-1 credential", secretCanary},
				{"the access token", dpatCanary},
				{"private key material", keyMaterial},
			} {
				if strings.Contains(logged, canary.value) {
					t.Errorf("%s/%d: %s appeared in the log:\n%s", mechanism, status, canary.label, logged)
				}
			}
			// No compact JWS may be logged, only its identifiers.
			if strings.Contains(logged, ".ey") {
				t.Errorf("%s/%d: a compact JWS appeared in the log:\n%s", mechanism, status, logged)
			}
			if err != nil {
				assertNoCredentialInMessage(t, err.Error())
			}
			if err == nil {
				assertNoCredentialInMessage(t, tok.String())
			}
		}
	}
}

func TestProviderStringDoesNotRenderCredentials(t *testing.T) {
	f := loadAssertionFixture(t)
	const canary = "sat_CANARY_ffffffff"
	secret, err := NewOrgServiceSharedSecretTokenProvider(OrgServiceSharedSecretConfig{
		Endpoint: "https://orgservice.example.com/t", ServiceAccountID: "svc-a",
		SharedSecret: canary, Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("constructing: %v", err)
	}
	assertion, err := NewOrgServiceAssertionTokenProvider(OrgServiceAssertionConfig{
		Endpoint:          "https://orgservice.example.com/t",
		STSIssuer:         "https://sts.svc.example.cloud/auth/aws/eu-central-1",
		ServiceAccountID:  "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60",
		RequestCredential: canary,
		Kid:               "key_1",
		PrivateKeyPEM:     f.TestPrivateKeyPEM,
		Logger:            quietLogger(),
	})
	if err != nil {
		t.Fatalf("constructing: %v", err)
	}
	for _, rendered := range []string{
		secret.String(), fmt.Sprintf("%v", secret), fmt.Sprintf("%+v", secret),
		assertion.String(), fmt.Sprintf("%v", assertion), fmt.Sprintf("%+v", assertion),
	} {
		if strings.Contains(rendered, "CANARY") {
			t.Errorf("a credential appeared in a provider rendering: %s", rendered)
		}
		if strings.Contains(rendered, "BEGIN PRIVATE KEY") {
			t.Errorf("key material appeared in a provider rendering: %s", rendered)
		}
	}
}

// --- DPAT-10: single flight, via the existing token manager ---

func TestSingleFlightThroughTheTokenManager(t *testing.T) {
	var exchanges atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		exchanges.Add(1)
		// Hold the response briefly so callers genuinely overlap.
		time.Sleep(120 * time.Millisecond)
		_, _ = w.Write([]byte(`{"access_token":"opaque.dpat.value","expires_in":3600}`))
	}))
	defer srv.Close()

	manager := NewDefaultTokenManager(loopbackSecretProvider(t, srv.URL, "sat_s3cret"), NewInMemoryTokenCache())
	defer func() { _ = manager.Close() }()

	const callers = 32
	done := make(chan error, callers)
	start := make(chan struct{})
	for range callers {
		go func() {
			<-start
			tok, err := manager.GetToken(context.Background(), TokenRequest{Audience: "edelbyte:data-plane"})
			if err == nil && tok.Token != "opaque.dpat.value" {
				err = fmt.Errorf("unexpected token %q", tok.Token)
			}
			done <- err
		}()
	}
	close(start)
	for range callers {
		if err := <-done; err != nil {
			t.Fatalf("caller failed: %v", err)
		}
	}
	if got := exchanges.Load(); got != 1 {
		t.Errorf("expected exactly one exchange for %d concurrent callers, saw %d", callers, got)
	}
}

// --- helpers ---

func loopbackSecretProvider(t *testing.T, endpoint, secret string) *OrgServiceSharedSecretTokenProvider {
	t.Helper()
	p, err := NewOrgServiceSharedSecretTokenProvider(OrgServiceSharedSecretConfig{
		Endpoint:               endpoint,
		ServiceAccountID:       "svc-a",
		SharedSecret:           secret,
		Logger:                 quietLogger(),
		allowPlaintextLoopback: true,
	})
	if err != nil {
		t.Fatalf("constructing the loopback provider: %v", err)
	}
	return p
}

func loopbackAssertionProvider(
	t *testing.T, endpoint, pem, credential string, lifetime time.Duration,
) *OrgServiceAssertionTokenProvider {
	t.Helper()
	p, err := NewOrgServiceAssertionTokenProvider(OrgServiceAssertionConfig{
		Endpoint:               endpoint,
		STSIssuer:              "https://sts.svc.example.cloud/auth/aws/eu-central-1",
		ServiceAccountID:       "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60",
		RequestCredential:      credential,
		Kid:                    "key_1",
		PrivateKeyPEM:          pem,
		AssertionLifetime:      lifetime,
		Logger:                 quietLogger(),
		allowPlaintextLoopback: true,
	})
	if err != nil {
		t.Fatalf("constructing the loopback assertion provider: %v", err)
	}
	return p
}

func decodeClaims(t *testing.T, compactJWS string) map[string]any {
	t.Helper()
	parts := strings.Split(compactJWS, ".")
	if len(parts) != 3 {
		t.Fatalf("not a compact JWS: %q", compactJWS)
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decoding claims: %v", err)
	}
	var claims map[string]any
	if err := json.Unmarshal(raw, &claims); err != nil {
		t.Fatalf("parsing claims: %v", err)
	}
	return claims
}

func assertNoCredentialInMessage(t *testing.T, message string) {
	t.Helper()
	for _, needle := range []string{"CANARY", "s3cret", "sat_s3cret", "BEGIN PRIVATE KEY"} {
		if strings.Contains(message, needle) {
			t.Errorf("a credential appeared in a message: %s", message)
		}
	}
}

func durationPtr(d time.Duration) *time.Duration { return &d }
