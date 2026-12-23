package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// DISC-12: the metadata URL is built per RFC 9728 section 3.1 for every cluster-URL shape.
func TestProtectedResourceMetadataURL(t *testing.T) {
	manifest, _ := loadAuthManifest(t)
	if len(manifest.MetadataURL) == 0 {
		t.Fatal("manifest.auth.metadataUrl is empty")
	}
	for _, tc := range manifest.MetadataURL {
		got, err := ProtectedResourceMetadataURL(tc.ClusterURL)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.ClusterURL, err)
		}
		if got != tc.MetadataURL {
			t.Errorf("%s:\n got %s\nwant %s", tc.ClusterURL, got, tc.MetadataURL)
		}
	}
}

func TestProtectedResourceMetadataURL_Rejects(t *testing.T) {
	manifest, _ := loadAuthManifest(t)
	if len(manifest.MetadataURLRejects) == 0 {
		t.Fatal("manifest.auth.metadataUrlRejects is empty")
	}
	for _, bad := range manifest.MetadataURLRejects {
		if _, err := ProtectedResourceMetadataURL(bad); err == nil {
			t.Errorf("%q: expected an error", bad)
		} else if kind := kindOf(t, err); kind != KindMetadataMalformed {
			t.Errorf("%q: kind = %s, want %s", bad, kind, KindMetadataMalformed)
		}
	}
}

// An advertised issuer written with an empty port (a bare trailing colon) resolves to the elided
// authority, with no dangling colon. The shared cluster cases pin the cluster-URL site; this pins
// the sibling issuer site, which routes through the same normalizeAuthority.
func TestEntraAuthority_ElidesEmptyIssuerPort(t *testing.T) {
	meta := &ProtectedResourceMetadata{
		AuthorizationServers: []string{
			"https://login.microsoftonline.com:/11111111-2222-3333-4444-555555555555/v2.0",
		},
	}
	got, err := meta.EntraAuthority("")
	if err != nil {
		t.Fatalf("EntraAuthority: unexpected error: %v", err)
	}
	const want = "https://login.microsoftonline.com/11111111-2222-3333-4444-555555555555"
	if got.Authority != want {
		t.Errorf("Authority = %q, want %q", got.Authority, want)
	}
	if got.TenantID != "11111111-2222-3333-4444-555555555555" {
		t.Errorf("TenantID = %q", got.TenantID)
	}
}

// DISC-1 to DISC-11: resolution outcomes for every shared document fixture.
func TestProtectedResourceMetadata_Resolution(t *testing.T) {
	manifest, dir := loadAuthManifest(t)

	for name, doc := range manifest.Documents {
		t.Run(name, func(t *testing.T) {
			meta, err := ParseProtectedResourceMetadata(readFixture(t, dir, doc.Fixture))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}

			// Optional fields: an absent list must behave as an empty one.
			if doc.ResourceAbsent && meta.Resource != "" {
				t.Errorf("resource = %q, want absent", meta.Resource)
			}
			if !doc.ResourceAbsent && doc.Resource != "" && meta.Resource != doc.Resource {
				t.Errorf("resource = %q, want %q", meta.Resource, doc.Resource)
			}
			if doc.ScopesSupportedAbsent && len(meta.ScopesSupported) != 0 {
				t.Errorf("scopes_supported = %v, want absent", meta.ScopesSupported)
			}
			if doc.AuthorizationServersAbsent && len(meta.AuthorizationServers) != 0 {
				t.Errorf("authorization_servers = %v, want absent", meta.AuthorizationServers)
			}
			assertStrings(t, "scopesSupported", meta.ScopesSupported, doc.ScopesSupported)
			assertStrings(t, "authorizationServers", meta.AuthorizationServers, doc.AuthorizationServers)
			assertStrings(t, "bearerMethodsSupported",
				meta.BearerMethodsSupported, doc.BearerMethodsSupported)

			// Scope and audience.
			scope, scopeErr := meta.EntraScope()
			if doc.EntraScopeError != nil {
				assertDiscoveryError(t, scopeErr, *doc.EntraScopeError)
			} else if doc.EntraScope != "" {
				if scopeErr != nil {
					t.Fatalf("EntraScope: unexpected error: %v", scopeErr)
				}
				if scope != doc.EntraScope {
					t.Errorf("EntraScope = %q, want %q", scope, doc.EntraScope)
				}
				audience, err := meta.EntraAudience()
				if err != nil {
					t.Fatalf("EntraAudience: unexpected error: %v", err)
				}
				if audience != doc.EntraAudience {
					t.Errorf("EntraAudience = %q, want %q", audience, doc.EntraAudience)
				}
			}

			// No fallback derivation is ever permitted.
			for _, forbidden := range doc.MustNotResolveTo {
				if scope == forbidden {
					t.Errorf("EntraScope resolved to the forbidden value %q", forbidden)
				}
			}
			if scope != "" && meta.Resource != "" && strings.Contains(scope, meta.Resource) &&
				!strings.HasPrefix(meta.Resource, "api://") {
				t.Errorf("EntraScope %q was derived from resource %q", scope, meta.Resource)
			}

			// Tenants, in document order.
			if doc.EntraTenants != nil {
				assertStrings(t, "EntraTenants", meta.EntraTenants(), doc.EntraTenants)
			}

			// Authority with no tenant preference.
			authority, authErr := meta.EntraAuthority("")
			switch {
			case doc.EntraAuthorityError != nil:
				assertDiscoveryError(t, authErr, *doc.EntraAuthorityError)
			case doc.EntraAuthority != "":
				if authErr != nil {
					t.Fatalf("EntraAuthority(\"\"): unexpected error: %v", authErr)
				}
				if authority.Authority != doc.EntraAuthority {
					t.Errorf("EntraAuthority = %q, want %q",
						authority.Authority, doc.EntraAuthority)
				}
			}

			// Authority selected by tenant.
			for tenant, want := range doc.AuthorityForTenant {
				got, err := meta.EntraAuthority(tenant)
				if err != nil {
					t.Fatalf("EntraAuthority(%q): unexpected error: %v", tenant, err)
				}
				if got.Authority != want {
					t.Errorf("EntraAuthority(%q) = %q, want %q", tenant, got.Authority, want)
				}
				if !strings.EqualFold(got.TenantID, tenant) {
					t.Errorf("EntraAuthority(%q).TenantID = %q", tenant, got.TenantID)
				}
			}
			for tenant, expected := range doc.AuthorityForTenantError {
				_, err := meta.EntraAuthority(tenant)
				assertDiscoveryError(t, err, expected)
			}
		})
	}
}

// DISC-3: a legacy document, whose resource still carries api://<app-id>, resolves identically to
// the current one, so one client works against both cluster generations.
func TestProtectedResourceMetadata_LegacyAndCurrentAgree(t *testing.T) {
	manifest, dir := loadAuthManifest(t)
	current, ok := manifest.Documents["entra_single_tenant"]
	if !ok {
		t.Fatal("missing entra_single_tenant document")
	}
	legacy, ok := manifest.Documents["legacy_resource_audience"]
	if !ok {
		t.Fatal("missing legacy_resource_audience document")
	}

	currentMeta, err := ParseProtectedResourceMetadata(readFixture(t, dir, current.Fixture))
	if err != nil {
		t.Fatalf("parse current: %v", err)
	}
	legacyMeta, err := ParseProtectedResourceMetadata(readFixture(t, dir, legacy.Fixture))
	if err != nil {
		t.Fatalf("parse legacy: %v", err)
	}
	if currentMeta.Resource == legacyMeta.Resource {
		t.Fatal("fixtures must differ in resource for this test to mean anything")
	}

	currentScope, err := currentMeta.EntraScope()
	if err != nil {
		t.Fatalf("current scope: %v", err)
	}
	legacyScope, err := legacyMeta.EntraScope()
	if err != nil {
		t.Fatalf("legacy scope: %v", err)
	}
	if currentScope != legacyScope {
		t.Errorf("scope differs across cluster generations: %q vs %q", currentScope, legacyScope)
	}
}

func TestDiscoverProtectedResource_Success(t *testing.T) {
	manifest, dir := loadAuthManifest(t)
	doc := manifest.Documents["entra_single_tenant"]
	body := readFixture(t, dir, doc.Fixture)

	var gotPath string
	var sawAuthorization bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		if r.Header.Get("Authorization") != "" {
			sawAuthorization = true
		}
		if r.URL.Path != ProtectedResourcePath {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	meta, err := DiscoverProtectedResource(context.Background(), srv.URL, srv.Client())
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if gotPath != ProtectedResourcePath {
		t.Errorf("requested path = %q, want %q", gotPath, ProtectedResourcePath)
	}
	// DISC-16: the request must carry no credential.
	if sawAuthorization {
		t.Error("discovery sent an Authorization header")
	}
	if meta.MetadataURL != srv.URL+ProtectedResourcePath {
		t.Errorf("MetadataURL = %q", meta.MetadataURL)
	}
	scope, err := meta.EntraScope()
	if err != nil {
		t.Fatalf("EntraScope: %v", err)
	}
	if scope != doc.EntraScope {
		t.Errorf("scope = %q, want %q", scope, doc.EntraScope)
	}
}

// DISC-15: 404 is the contractual "nothing advertised" signal and must be distinguishable.
func TestDiscoverProtectedResource_StatusMapping(t *testing.T) {
	cases := []struct {
		status int
		want   DiscoveryErrorKind
	}{
		{http.StatusNotFound, KindMetadataNotPublished},
		{http.StatusInternalServerError, KindMetadataUnavailable},
		{http.StatusUnauthorized, KindMetadataUnavailable},
		{http.StatusMethodNotAllowed, KindMetadataUnavailable},
	}
	for _, tc := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
		}))
		_, err := DiscoverProtectedResource(context.Background(), srv.URL, srv.Client())
		srv.Close()
		if err == nil {
			t.Fatalf("HTTP %d: expected an error", tc.status)
		}
		if kind := kindOf(t, err); kind != tc.want {
			t.Errorf("HTTP %d: kind = %s, want %s", tc.status, kind, tc.want)
		}
		var de *DiscoveryError
		if errors.As(err, &de) && de.StatusCode != tc.status {
			t.Errorf("HTTP %d: StatusCode = %d", tc.status, de.StatusCode)
		}
	}
}

// A body that is valid JSON but not an object must be rejected. Every field is optional, so
// "null" would otherwise unmarshal into an empty document and hide a broken endpoint.
func TestParseProtectedResourceMetadata_RejectsNonObjects(t *testing.T) {
	for _, body := range []string{"<html>not json</html>", "[]", "null", `"a string"`, ""} {
		_, err := ParseProtectedResourceMetadata([]byte(body))
		if err == nil {
			t.Errorf("%q: expected an error", body)
			continue
		}
		if kind := kindOf(t, err); kind != KindMetadataMalformed {
			t.Errorf("%q: kind = %s, want %s", body, kind, KindMetadataMalformed)
		}
	}
}

func TestDiscoverProtectedResource_Malformed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("<html>not json</html>"))
	}))
	defer srv.Close()

	_, err := DiscoverProtectedResource(context.Background(), srv.URL, srv.Client())
	if err == nil {
		t.Fatal("expected an error")
	}
	if kind := kindOf(t, err); kind != KindMetadataMalformed {
		t.Errorf("kind = %s, want %s", kind, KindMetadataMalformed)
	}
	if !strings.Contains(err.Error(), "not json") {
		t.Errorf("error should carry a body excerpt: %v", err)
	}
}

// DISC-20: a cluster URL refused for plaintext http to a non-loopback host sends nothing.
func TestDiscoverProtectedResource_RefusedURLSendsNothing(t *testing.T) {
	rt := &recordingTransport{next: http.DefaultTransport}

	_, err := DiscoverProtectedResource(context.Background(), "http://10.0.0.5:8080", &http.Client{Transport: rt})
	if kind := kindOf(t, err); kind != KindMetadataMalformed {
		t.Errorf("kind = %s, want %s", kind, KindMetadataMalformed)
	}
	if len(rt.hosts) != 0 {
		t.Errorf("requests sent to %v for a refused cluster URL", rt.hosts)
	}
}

// credentialURLs are refused cluster URLs whose userinfo (alice, PWLEAK) no error may show.
var credentialURLs = []string{
	"https://alice:PWLEAK@/edelbyte",
	"https://alice:PW LEAK@x.edelbyte.cloud",
	"ftp://alice:PWLEAK@x.edelbyte.cloud",
	"https://alice:PWLEAK@x.edelbyte.cloud:99999",
	"https:/alice:PWLEAK@x.edelbyte.cloud",
	"https:/\\alice:PWLEAK@x.edelbyte.cloud",
	"https:\\/alice:PWLEAK@x.edelbyte.cloud",
	"https:\t//alice:PWLEAK@x.edelbyte.cloud",
	"https://alice:PWLEAK@[::1",
	"https://alice:PW#LEAK@x.edelbyte.cloud",
	"https://alice:PW/LEAK@x.edelbyte.cloud",
	"https://alice:123/PWLEAK@x.edelbyte.cloud",
	"http://alice:123#PWLEAK@x.edelbyte.cloud",
}

// chainText is every error in err's tree, each as %v and %#v, so a cause that is kept but not
// printed is still seen.
func chainText(err error) string {
	var b strings.Builder
	var walk func(error)
	walk = func(e error) {
		if e == nil {
			return
		}
		fmt.Fprintf(&b, "%v\n%#v\n", e, e)
		switch u := e.(type) {
		case interface{ Unwrap() error }:
			walk(u.Unwrap())
		case interface{ Unwrap() []error }:
			for _, x := range u.Unwrap() {
				walk(x)
			}
		}
	}
	walk(err)
	return b.String()
}

// A refused cluster URL is named in the error only when it embeds no credentials.
func TestProtectedResourceMetadataURL_RefusalHidesUserinfo(t *testing.T) {
	for _, raw := range credentialURLs {
		_, err := ProtectedResourceMetadataURL(raw)
		if err == nil {
			t.Fatalf("%q: expected an error", raw)
		}
		_, fetchErr := DiscoverProtectedResource(context.Background(), raw, nil)
		for _, e := range []error{err, fetchErr} {
			if kind := kindOf(t, e); kind != KindMetadataMalformed {
				t.Errorf("%q: kind = %s, want %s", raw, kind, KindMetadataMalformed)
			}
			if text := chainText(e); strings.Contains(text, "alice") || strings.Contains(text, "PW") {
				t.Errorf("%q: the error shows the credentials:\n%s", raw, text)
			}
		}
	}
	_, err := ProtectedResourceMetadataURL("ftp://x.edelbyte.cloud")
	if err == nil || !strings.Contains(err.Error(), `"ftp://x.edelbyte.cloud"`) {
		t.Errorf("a URL without credentials should be quoted: %v", err)
	}
}

// DISC-16: a redirect must not be chased while deciding where to send a token.
func TestDiscoverProtectedResource_DoesNotFollowRedirects(t *testing.T) {
	var elsewhereHits int
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		elsewhereHits++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"bearer_methods_supported":["header"]}`))
	}))
	defer elsewhere.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL+ProtectedResourcePath, http.StatusFound)
	}))
	defer srv.Close()

	_, err := DiscoverProtectedResource(context.Background(), srv.URL, srv.Client())
	if err == nil {
		t.Fatal("expected an error rather than a followed redirect")
	}
	if elsewhereHits != 0 {
		t.Errorf("redirect target was fetched %d times", elsewhereHits)
	}
	if kind := kindOf(t, err); kind != KindMetadataUnavailable {
		t.Errorf("kind = %s, want %s", kind, KindMetadataUnavailable)
	}
}

// The caller's client must not be mutated by the discovery transport policy.
func TestDiscoverProtectedResource_DoesNotMutateCallerClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"bearer_methods_supported":["header"]}`))
	}))
	defer srv.Close()

	caller := srv.Client()
	if caller.CheckRedirect != nil {
		t.Fatal("precondition: the test client should have no redirect policy")
	}
	if _, err := DiscoverProtectedResource(context.Background(), srv.URL, caller); err != nil {
		t.Fatalf("discover: %v", err)
	}
	if caller.CheckRedirect != nil {
		t.Error("discovery mutated the caller's http.Client")
	}
	if caller.Timeout != 0 {
		t.Error("discovery mutated the caller's timeout")
	}
}

// --- helpers ---

func kindOf(t *testing.T, err error) DiscoveryErrorKind {
	t.Helper()
	var de *DiscoveryError
	if !errors.As(err, &de) {
		t.Fatalf("error is not a *DiscoveryError: %v", err)
	}
	return de.Kind
}

func assertDiscoveryError(t *testing.T, err error, expected authExpectedError) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected a %s error", expected.ErrorKind)
	}
	if got := string(kindOf(t, err)); got != expected.ErrorKind {
		t.Errorf("kind = %s, want %s", got, expected.ErrorKind)
	}
	for _, mention := range expected.MustMention {
		if !strings.Contains(err.Error(), mention) {
			t.Errorf("error must mention %q, got: %v", mention, err)
		}
	}
}

func assertStrings(t *testing.T, label string, got, want []string) {
	t.Helper()
	if want == nil {
		return
	}
	if len(got) != len(want) {
		t.Errorf("%s = %v, want %v", label, got, want)
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s[%d] = %q, want %q", label, i, got[i], want[i])
		}
	}
}
