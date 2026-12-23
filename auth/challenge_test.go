package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// DISC-13: every recorded WWW-Authenticate shape parses to the expected values.
func TestParseBearerChallenge(t *testing.T) {
	manifest, _ := loadAuthManifest(t)
	if len(manifest.Challenges) == 0 {
		t.Fatal("manifest.auth.challenges is empty")
	}

	for _, tc := range manifest.Challenges {
		t.Run(tc.Name, func(t *testing.T) {
			values := tc.Headers
			if values == nil {
				values = []string{tc.Header}
			}

			got, ok := ParseBearerChallenge(values)
			if tc.Expected == nil {
				if ok {
					t.Fatalf("expected no Bearer challenge, got %+v", got)
				}
				if got != (BearerChallenge{}) {
					t.Errorf("expected the zero value, got %+v", got)
				}
				return
			}
			if !ok {
				t.Fatal("expected a Bearer challenge")
			}
			want := BearerChallenge{
				Realm:            tc.Expected.Realm,
				Error:            tc.Expected.Error,
				ErrorDescription: tc.Expected.ErrorDescription,
				ResourceMetadata: tc.Expected.ResourceMetadata,
				Scope:            tc.Expected.Scope,
			}
			if got != want {
				t.Errorf("\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

// RFC 7235 quoted-string escaping: error_description may echo attacker-controlled claims, so the
// gateway escapes backslashes and quotes. A parser that ignores that mangles the text.
func TestParseBearerChallenge_UnescapesQuotedStrings(t *testing.T) {
	header := `Bearer error="invalid_token", ` +
		`error_description="Token \"aud\" claim is c:\\path, not ours", ` +
		`scope="api://app/.default"`

	got, ok := ParseBearerChallenge([]string{header})
	if !ok {
		t.Fatal("expected a Bearer challenge")
	}
	want := `Token "aud" claim is c:\path, not ours`
	if got.ErrorDescription != want {
		t.Errorf("error_description =\n %q\nwant %q", got.ErrorDescription, want)
	}
	// A comma inside a quoted value must not end the parameter list.
	if got.Scope != "api://app/.default" {
		t.Errorf("scope = %q", got.Scope)
	}
}

// A scheme name appearing inside a parameter value must not be mistaken for a challenge.
func TestParseBearerChallenge_IgnoresSchemeNamesInsideValues(t *testing.T) {
	got, ok := ParseBearerChallenge([]string{`Basic realm="use Bearer instead", error="nope"`})
	if ok {
		t.Fatalf("expected no Bearer challenge, got %+v", got)
	}

	got, ok = ParseBearerChallenge([]string{`Basic realm=bearer, Bearer scope="api://app/.default"`})
	if !ok {
		t.Fatal("expected the real Bearer challenge to be found")
	}
	if got.Scope != "api://app/.default" {
		t.Errorf("scope = %q", got.Scope)
	}
	if got.Realm != "" {
		t.Errorf("realm = %q, want empty: it belongs to the Basic challenge", got.Realm)
	}
}

func TestParseBearerChallenge_Empty(t *testing.T) {
	for _, values := range [][]string{nil, {}, {""}, {"   "}, {","}} {
		if _, ok := ParseBearerChallenge(values); ok {
			t.Errorf("%q: expected no challenge", values)
		}
	}
}

// The realistic end-to-end shape: a 401 from a cluster carries the scope to ask for, so a client
// needs no metadata round trip.
func TestParseBearerChallenge_FromLiveShaped401(t *testing.T) {
	const scope = "api://a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d/.default"
	const metadataURL = "https://cluster.example.edelbyte.cloud" + ProtectedResourcePath

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("WWW-Authenticate",
			`Bearer realm="edelbyte", error="invalid_request", `+
				`error_description="Missing Authorization header", `+
				`resource_metadata="`+metadataURL+`", scope="`+scope+`"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d", resp.StatusCode)
	}

	challenge, ok := ParseBearerChallenge(resp.Header.Values("WWW-Authenticate"))
	if !ok {
		t.Fatal("expected a Bearer challenge")
	}
	if challenge.Scope != scope {
		t.Errorf("scope = %q, want %q", challenge.Scope, scope)
	}
	if challenge.ResourceMetadata != metadataURL {
		t.Errorf("resource_metadata = %q, want %q", challenge.ResourceMetadata, metadataURL)
	}
	if challenge.Error != "invalid_request" {
		t.Errorf("error = %q", challenge.Error)
	}
}
