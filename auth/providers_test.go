package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// tokenJSON builds a minimal OAuth2 token response body.
func tokenJSON(token string, expiresIn int) []byte {
	b, _ := json.Marshal(map[string]any{
		"access_token": token,
		"token_type":   "Bearer",
		"expires_in":   expiresIn,
	})
	return b
}

// newTokenServer starts a test server that returns the given token on every POST.
func newTokenServer(t *testing.T, token string, statusCode int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if statusCode != http.StatusOK {
			http.Error(w, "error", statusCode)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(tokenJSON(token, 3600))
	}))
}

// ---- KeycloakTokenProvider ----

func TestKeycloakTokenProvider_GetToken_Success(t *testing.T) {
	want := "keycloak-access-token"
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(tokenJSON(want, 300))
	}))
	defer srv.Close()

	realmURL := srv.URL + "/realms/test"
	p := NewKeycloakTokenProvider(realmURL, "kc-client", "kc-secret", nil, srv.Client())

	tok, err := p.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken error: %v", err)
	}
	if tok.Token != want {
		t.Fatalf("token: got %q, want %q", tok.Token, want)
	}
	wantPath := "/realms/test/protocol/openid-connect/token"
	if gotPath != wantPath {
		t.Fatalf("path: got %q, want %q", gotPath, wantPath)
	}
}

func TestKeycloakTokenProvider_CacheKey(t *testing.T) {
	p := NewKeycloakTokenProvider("http://kc/realms/r1", "cid", "sec", nil, nil)
	key := p.CacheKeyFor(TokenRequest{})
	if key.Provider != "keycloak" {
		t.Fatalf("provider: got %q, want keycloak", key.Provider)
	}
	if !strings.Contains(key.Tenant, "r1") {
		t.Fatalf("tenant should contain realm: got %q", key.Tenant)
	}
	if key.ClientID != "cid" {
		t.Fatalf("clientID: got %q, want cid", key.ClientID)
	}
}

func TestKeycloakTokenProvider_Close(t *testing.T) {
	p := NewKeycloakTokenProvider("http://kc/realms/r", "c", "s", nil, nil)
	if err := p.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
}

// ---- OIDCTokenProvider ----

func TestOIDCTokenProvider_GetToken_Success(t *testing.T) {
	want := "oidc-access-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			disc := map[string]string{"token_endpoint": "http://" + r.Host + "/token"}
			b, _ := json.Marshal(disc)
			_, _ = w.Write(b)
		case "/token":
			_, _ = w.Write(tokenJSON(want, 600))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	p := must(NewOIDCTokenProvider(srv.URL, "oidc-client", "oidc-secret", []string{"openid"}, srv.Client()))
	tok, err := p.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken error: %v", err)
	}
	if tok.Token != want {
		t.Fatalf("token: got %q, want %q", tok.Token, want)
	}
}

// recordingTransport records each request's host and sends only loopback ones on.
type recordingTransport struct {
	next  http.RoundTripper
	hosts []string
}

func (rt *recordingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	rt.hosts = append(rt.hosts, r.URL.Hostname())
	if r.URL.Hostname() != "127.0.0.1" {
		return nil, errors.New("test: no network")
	}
	return rt.next.RoundTrip(r)
}

// The client secret travels in Basic auth: plaintext only to a loopback IdP.
func TestOIDCTokenProvider_PlaintextRefusedExceptLoopback(t *testing.T) {
	t.Run("issuer", func(t *testing.T) {
		rt := &recordingTransport{next: http.DefaultTransport}
		_, err := NewOIDCTokenProvider("http://idp.example.com", "c", "s", nil, &http.Client{Transport: rt})
		if err == nil || !strings.Contains(err.Error(), "issuerURL must use https") {
			t.Fatalf("err = %v, want issuerURL must use https", err)
		}
		if len(rt.hosts) != 0 {
			t.Fatalf("requests sent to %v, want none", rt.hosts)
		}
	})

	t.Run("discovered token endpoint", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"token_endpoint":"http://idp.example.com/token"}`))
		}))
		defer srv.Close()
		rt := &recordingTransport{next: srv.Client().Transport}
		p := must(NewOIDCTokenProvider(srv.URL, "c", "s", nil, &http.Client{Transport: rt}))
		_, err := p.GetToken(context.Background(), TokenRequest{})
		if err == nil || !strings.Contains(err.Error(), "token_endpoint must use https") {
			t.Fatalf("err = %v, want token_endpoint must use https", err)
		}
		for _, h := range rt.hosts {
			if h == "idp.example.com" {
				t.Fatal("the client secret was sent to a plaintext token endpoint")
			}
		}
	})
}

func TestOIDCTokenProvider_DiscoveryFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer srv.Close()

	p := must(NewOIDCTokenProvider(srv.URL, "oidc-client", "oidc-secret", nil, srv.Client()))
	_, err := p.GetToken(context.Background(), TokenRequest{})
	if err == nil {
		t.Fatal("expected error on discovery failure")
	}
	var pue *ProviderUnavailableError
	if !errors.As(err, &pue) {
		t.Fatalf("expected *ProviderUnavailableError, got %T: %v", err, err)
	}
}

func TestOIDCTokenProvider_CacheKey(t *testing.T) {
	p := must(NewOIDCTokenProvider("https://idp.example.com", "oidc-client", "sec", []string{"openid"}, nil))
	key := p.CacheKeyFor(TokenRequest{})
	if key.Provider != "oidc" {
		t.Fatalf("provider: got %q, want oidc", key.Provider)
	}
	if key.Tenant != "https://idp.example.com" {
		t.Fatalf("tenant: got %q, want https://idp.example.com", key.Tenant)
	}
	if key.ClientID != "oidc-client" {
		t.Fatalf("clientID: got %q, want oidc-client", key.ClientID)
	}
}

func TestOIDCTokenProvider_Close(t *testing.T) {
	p := must(NewOIDCTokenProvider("https://idp.example.com", "c", "s", nil, nil))
	if err := p.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
}

// TestNoTokenInLogs verifies that token values never appear in slog output.
func TestNoTokenInLogs(t *testing.T) {
	secret := "SUPER_SECRET_TOKEN_SHOULD_NOT_BE_LOGGED_xyz987"
	srv := newTokenServer(t, secret, http.StatusOK)
	defer srv.Close()

	p := NewKeycloakTokenProvider(srv.URL, "test-client", "test-secret", []string{"scope"}, srv.Client())

	// Redirect slog output to a buffer for the duration of this test.
	var logBuf bytes.Buffer
	handler := slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})
	old := slog.Default()
	slog.SetDefault(slog.New(handler))
	defer slog.SetDefault(old)

	tok, err := p.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken error: %v", err)
	}
	if tok.Token != secret {
		t.Fatalf("token: got %q, want %q", tok.Token, secret)
	}

	// Assert the secret token value does not appear anywhere in the log output.
	if strings.Contains(logBuf.String(), secret) {
		t.Fatalf("token value %q appeared in slog output:\n%s", secret, logBuf.String())
	}
}
