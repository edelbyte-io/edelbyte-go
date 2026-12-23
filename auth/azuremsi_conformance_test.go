package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// AzureMsiTokenProvider (the managed-identity leg) parses the same shared recorded IMDS
// responses identically in every SDK.
func TestAzureMsiTokenProvider_ConformanceFixtures(t *testing.T) {
	manifest, _ := loadAuthManifest(t)
	fixtures := manifest.AzureMsi.Responses
	if len(fixtures) == 0 {
		t.Fatal("manifest.auth.azureMsi.responses is empty")
	}

	for _, fixture := range fixtures {
		t.Run(fixture.Name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(fixture.StatusCode)
				_ = json.NewEncoder(w).Encode(fixture.Body)
			}))
			defer server.Close()

			provider := must(NewAzureMsiTokenProvider("https://edelbyte.io", ""))
			provider.baseURL = server.URL

			token, err := provider.GetToken(context.Background(), TokenRequest{})

			if fixture.ExpectError {
				if err == nil {
					t.Fatalf("%s: expected an error", fixture.Name)
				}
				wantStatus := fmt.Sprintf("HTTP %d", fixture.ExpectedErrorStatusCode)
				if !strings.Contains(err.Error(), wantStatus) {
					t.Errorf("%s: error = %q, want it to mention %q", fixture.Name, err.Error(), wantStatus)
				}
				return
			}
			if err != nil {
				t.Fatalf("%s: GetToken: %v", fixture.Name, err)
			}

			wantToken, _ := fixture.Expected["accessToken"].(string)
			if token.Token != wantToken {
				t.Errorf("%s: Token = %q, want %q", fixture.Name, token.Token, wantToken)
			}

			expiresOn, hasExpiry := fixture.Expected["expiresOnEpochSeconds"].(float64)
			// No expires_on: assumedExpiry, as in Java.
			if !hasExpiry || fixture.Expected["expiresOnEpochSeconds"] == nil {
				if token.ExpiresAt == nil || time.Until(*token.ExpiresAt) > assumedLifetime {
					t.Errorf("%s: ExpiresAt = %v, want within %v", fixture.Name, token.ExpiresAt, assumedLifetime)
				}
				return
			}
			want := time.Unix(int64(expiresOn), 0).UTC()
			if token.ExpiresAt == nil || !token.ExpiresAt.Equal(want) {
				t.Errorf("%s: ExpiresAt = %v, want %v", fixture.Name, token.ExpiresAt, want)
			}
		})
	}
}
