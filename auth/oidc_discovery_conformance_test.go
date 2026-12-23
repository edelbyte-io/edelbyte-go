package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// OIDCTokenProvider's issuer-based discovery resolves the same shared fixtures identically
// across every SDK.
func TestOIDCTokenProvider_DiscoveryConformanceFixtures(t *testing.T) {
	manifest, _ := loadAuthManifest(t)
	fixtures := manifest.ClientCredentialsDiscovery.Documents
	if len(fixtures) == 0 {
		t.Fatal("manifest.auth.clientCredentialsDiscovery.documents is empty")
	}

	for _, fixture := range fixtures {
		t.Run(fixture.Name, func(t *testing.T) {
			if fixture.Name == "unreachable_discovery_endpoint" {
				p := must(NewOIDCTokenProvider("http://127.0.0.1:1", "c", "s", nil, nil))
				if _, err := p.GetToken(context.Background(), TokenRequest{}); err == nil {
					t.Fatal("expected an error for an unreachable discovery endpoint")
				}
				return
			}

			body := decodeFixtureBody(fixture.Body)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(fixture.StatusCode)
				_, _ = w.Write(body)
			}))
			defer server.Close()

			p := must(NewOIDCTokenProvider(server.URL, "c", "s", nil, server.Client()))

			if fixture.ExpectError {
				_, err := p.GetToken(context.Background(), TokenRequest{})
				if err == nil {
					t.Fatalf("%s: expected an error", fixture.Name)
				}
				if !strings.Contains(err.Error(), "discovery") {
					t.Errorf("%s: error = %q, want it to mention discovery", fixture.Name, err.Error())
				}
				return
			}

			// Success fixtures record a fixed external token_endpoint (e.g.
			// "https://idp.example.com/oauth2/token") that isn't reachable from a test — invoke
			// discovery directly (the same call GetToken makes internally) rather than the full
			// GetToken, which would then try to reach that external URL over the network.
			tokenURL, err := p.resolveTokenURL(context.Background())
			if err != nil {
				t.Fatalf("%s: discovery failed: %v", fixture.Name, err)
			}
			wantEndpoint, _ := fixture.Expected["tokenEndpoint"].(string)
			if tokenURL != wantEndpoint {
				t.Errorf("%s: tokenURL = %q, want %q", fixture.Name, tokenURL, wantEndpoint)
			}
		})
	}
}
