package auth

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// The shared cross-SDK conformance suite lives at the repo root in conformance/. Every SDK loads
// the same fixture bytes and asserts against the same expectations in manifest.json, so behavioral
// equivalence is tested rather than assumed.
//
// The query and ingest modules each carry their own copy of this walk-up helper; the auth module
// got its own when the discovery scenarios brought the first shared auth fixtures.

// findConformanceDir walks up from the test's working directory to the repo-root conformance/ dir.
func findConformanceDir(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for range 10 {
		candidate := filepath.Join(dir, "conformance", "manifest.json")
		if _, err := os.Stat(candidate); err == nil {
			return filepath.Join(dir, "conformance")
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatal("could not locate conformance/manifest.json by walking up from the working directory")
	return ""
}

// authExpectedError is an expected typed failure: the language-neutral kind plus substrings the
// message must surface so it stays actionable.
type authExpectedError struct {
	ErrorKind   string   `json:"errorKind"`
	MustMention []string `json:"mustMention"`
}

// authDocument is one entry of manifest.auth.documents.
type authDocument struct {
	Fixture                    string   `json:"fixture"`
	Resource                   string   `json:"resource"`
	ResourceAbsent             bool     `json:"resourceAbsent"`
	AuthorizationServers       []string `json:"authorizationServers"`
	AuthorizationServersAbsent bool     `json:"authorizationServersAbsent"`
	ScopesSupported            []string `json:"scopesSupported"`
	ScopesSupportedAbsent      bool     `json:"scopesSupportedAbsent"`
	BearerMethodsSupported     []string `json:"bearerMethodsSupported"`

	EntraScope     string   `json:"entraScope"`
	EntraAudience  string   `json:"entraAudience"`
	EntraTenants   []string `json:"entraTenants"`
	EntraAuthority string   `json:"entraAuthority"`

	AuthorityForTenant map[string]string `json:"authorityForTenant"`

	EntraScopeError         *authExpectedError           `json:"entraScopeError"`
	EntraAuthorityError     *authExpectedError           `json:"entraAuthorityError"`
	AuthorityForTenantError map[string]authExpectedError `json:"authorityForTenantError"`

	MustNotResolveTo []string `json:"mustNotResolveTo"`
	Notes            string   `json:"notes"`
}

// authChallengeExpectation is the expected parse of a WWW-Authenticate challenge. A JSON null
// decodes to the empty string, which is exactly how an absent parameter is represented in Go.
type authChallengeExpectation struct {
	Realm            string `json:"realm"`
	Error            string `json:"error"`
	ErrorDescription string `json:"errorDescription"`
	ResourceMetadata string `json:"resourceMetadata"`
	Scope            string `json:"scope"`
}

// authChallengeCase is one entry of manifest.auth.challenges. Exactly one of Header or Headers is
// set; a nil Expected means no Bearer challenge is present at all.
type authChallengeCase struct {
	Name     string                    `json:"name"`
	Header   string                    `json:"header"`
	Headers  []string                  `json:"headers"`
	Expected *authChallengeExpectation `json:"expected"`
	Notes    string                    `json:"notes"`
}

type authMetadataURLCase struct {
	ClusterURL  string `json:"clusterUrl"`
	MetadataURL string `json:"metadataUrl"`
}

// tokenResponseFixture is one entry of manifest.auth.clientCredentials.responses or
// manifest.auth.azureMsi.responses.
type tokenResponseFixture struct {
	Name                    string         `json:"name"`
	StatusCode              int            `json:"statusCode"`
	Body                    map[string]any `json:"body"`
	Expected                map[string]any `json:"expected"`
	ExpectError             bool           `json:"expectError"`
	ExpectedErrorStatusCode int            `json:"expectedErrorStatusCode"`
	Notes                   string         `json:"notes"`
}

type tokenResponseSection struct {
	Description string                 `json:"description"`
	Responses   []tokenResponseFixture `json:"responses"`
}

// discoveryFixture is one entry of manifest.auth.clientCredentialsDiscovery.documents. Body is
// kept raw because it may be a JSON object (a discovery document) or a plain string (a
// deliberately-malformed body), depending on the fixture.
type discoveryFixture struct {
	Name        string          `json:"name"`
	StatusCode  int             `json:"statusCode"`
	Body        json.RawMessage `json:"body"`
	Expected    map[string]any  `json:"expected"`
	ExpectError bool            `json:"expectError"`
	ErrorPhase  string          `json:"errorPhase"`
	Notes       string          `json:"notes"`
}

type discoverySection struct {
	Description string             `json:"description"`
	Documents   []discoveryFixture `json:"documents"`
}

type authManifest struct {
	Documents                  map[string]authDocument `json:"documents"`
	MetadataURL                []authMetadataURLCase   `json:"metadataUrl"`
	MetadataURLRejects         []string                `json:"metadataUrlRejects"`
	Challenges                 []authChallengeCase     `json:"challenges"`
	ClientCredentials          tokenResponseSection    `json:"clientCredentials"`
	AzureMsi                   tokenResponseSection    `json:"azureMsi"`
	ClientCredentialsDiscovery discoverySection        `json:"clientCredentialsDiscovery"`
}

// decodeFixtureBody returns the raw HTTP response bytes a discoveryFixture's Body should serve:
// the string verbatim if Body is a JSON string, otherwise the raw JSON object bytes.
func decodeFixtureBody(raw json.RawMessage) []byte {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return []byte(s)
	}
	return raw
}

// loadAuthManifest returns the auth section of the shared manifest plus the conformance directory.
func loadAuthManifest(t *testing.T) (authManifest, string) {
	t.Helper()
	dir := findConformanceDir(t)
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var manifest struct {
		Auth authManifest `json:"auth"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	if len(manifest.Auth.Documents) == 0 {
		t.Fatal("manifest.auth.documents is empty")
	}
	return manifest.Auth, dir
}

// readFixture returns the raw bytes of a fixture referenced by a manifest entry.
func readFixture(t *testing.T, conformanceDir, relative string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(conformanceDir, filepath.FromSlash(relative)))
	if err != nil {
		t.Fatalf("read fixture %s: %v", relative, err)
	}
	return body
}
