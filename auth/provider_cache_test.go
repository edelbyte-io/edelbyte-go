package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingIdP answers discovery and token requests, counting token requests only.
func countingIdP(t *testing.T, expiresIn int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var tokens atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/.well-known/openid-configuration" {
			_ = json.NewEncoder(w).Encode(map[string]string{"token_endpoint": srv.URL + "/token"})
			return
		}

		time.Sleep(10 * time.Millisecond) // the calls of a burst overlap: without single-flight each makes a request
		n := tokens.Add(1)
		body := map[string]any{"access_token": fmt.Sprintf("tok-%d", n), "token_type": "Bearer"}
		if expiresIn > 0 {
			body["expires_in"] = expiresIn
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	return srv, &tokens
}

// Built-in network providers cache: repeated calls reuse one token until Invalidate.
func TestBuiltInProvidersCacheTokens(t *testing.T) {
	providers := map[string]func(srv *httptest.Server) TokenProvider{
		"keycloak": func(srv *httptest.Server) TokenProvider {
			return NewKeycloakTokenProvider(srv.URL, "c", "s", nil, srv.Client())
		},
		"oidc": func(srv *httptest.Server) TokenProvider {
			return must(NewOIDCTokenProvider(srv.URL, "c", "s", nil, srv.Client()))
		},
		"azure-msi": func(srv *httptest.Server) TokenProvider {
			p := must(NewAzureMsiTokenProvider("https://edelbyte.io", ""))
			p.baseURL = srv.URL
			return p
		},
		"sa-secret": func(srv *httptest.Server) TokenProvider {
			return loopbackSecretProvider(t, srv.URL, "sat_s3cret")
		},
	}

	for name, build := range providers {
		t.Run(name, func(t *testing.T) {
			srv, tokens := countingIdP(t, 3600)
			p := build(srv)

			for range 5 {
				if _, err := p.GetToken(context.Background(), TokenRequest{}); err != nil {
					t.Fatalf("GetToken: %v", err)
				}
			}
			if got := tokens.Load(); got != 1 {
				t.Fatalf("5 GetToken made %d token requests, want 1", got)
			}

			m, ok := p.(TokenManager)
			if !ok {
				t.Fatal("provider must implement TokenManager so a 401 can drop its token")
			}
			m.Invalidate(TokenRequest{})
			if _, err := p.GetToken(context.Background(), TokenRequest{}); err != nil {
				t.Fatalf("GetToken: %v", err)
			}
			if got := tokens.Load(); got != 2 {
				t.Errorf("after Invalidate: %d token requests, want 2", got)
			}

			// AUTH-10: 300 concurrent calls on a fresh provider send one token request.
			srv, tokens = countingIdP(t, 3600)
			p = build(srv)
			var wg sync.WaitGroup
			for range 300 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if _, err := p.GetToken(context.Background(), TokenRequest{}); err != nil {
						t.Errorf("GetToken: %v", err)
					}
				}()
			}
			wg.Wait()
			if got := tokens.Load(); got != 1 {
				t.Errorf("300 concurrent GetToken made %d token requests, want 1", got)
			}
		})
	}
}

// A cached provider's failure is its own error, not the manager's wrapper.
func TestProviderCacheKeepsProviderError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(srv.Close)

	p := NewKeycloakTokenProvider(srv.URL, "c", "s", nil, srv.Client())
	_, err := p.GetToken(context.Background(), TokenRequest{})

	var unavailable *ProviderUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("err = %T %v, want *ProviderUnavailableError", err, err)
	}
	var refresh *TokenRefreshError
	if errors.As(err, &refresh) {
		t.Errorf("err = %v, want no TokenRefreshError wrapper", err)
	}
}

// One failed discovery must not break the provider for good.
func TestOIDCTokenProviderRetriesFailedDiscovery(t *testing.T) {
	var discoveries atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/.well-known/openid-configuration" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(tokenJSON("tok", 3600))
			return
		}

		if discoveries.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"token_endpoint": srv.URL + "/token"})
	}))
	t.Cleanup(srv.Close)

	p := must(NewOIDCTokenProvider(srv.URL, "c", "s", nil, srv.Client()))
	if _, err := p.GetToken(context.Background(), TokenRequest{}); err == nil {
		t.Fatal("first GetToken: want the 503 discovery failure")
	}

	if _, err := p.GetToken(context.Background(), TokenRequest{}); err != nil {
		t.Fatalf("second GetToken: %v, want discovery retried", err)
	}
	if got := discoveries.Load(); got != 2 {
		t.Errorf("discovery requests = %d, want 2", got)
	}
}

// A response without a lifetime expires by the JWT exp, else after assumedLifetime.
func TestMissingLifetimeIsAssumed(t *testing.T) {
	srv, _ := countingIdP(t, 0)
	p := NewKeycloakTokenProvider(srv.URL, "c", "s", nil, srv.Client())

	tok, err := p.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if tok.ExpiresAt == nil {
		t.Fatal("ExpiresAt = nil: the token would be cached forever")
	}
	if d := time.Until(*tok.ExpiresAt); d < assumedLifetime-time.Minute || d > assumedLifetime {
		t.Errorf("expires in %v, want about %v", d, assumedLifetime)
	}
}

func TestAssumedExpiry(t *testing.T) {
	exp := time.Now().Add(time.Hour).Truncate(time.Second)
	claims := base64.RawURLEncoding.EncodeToString(fmt.Appendf(nil, `{"exp":%d}`, exp.Unix()))
	jwt := "eyJhbGciOiJub25lIn0." + claims + ".sig"

	if got := assumedExpiry(jwt); !got.Equal(exp) {
		t.Errorf("JWT: got %v, want exp %v", got, exp)
	}

	got := assumedExpiry("opaque-token")
	if d := time.Until(got); d < assumedLifetime-time.Minute || d > assumedLifetime {
		t.Errorf("opaque: expires in %v, want about %v", d, assumedLifetime)
	}
}
