package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// redirectPair starts a server that answers every request with a 307 to a second server, and
// returns both plus the second server's request counter. The second must never be hit.
func redirectPair(t *testing.T) (first *httptest.Server, hits *atomic.Int32) {
	t.Helper()
	hits = &atomic.Int32{}
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(tokenJSON("stolen", 3600))
	}))
	t.Cleanup(second.Close)
	first = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, second.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(first.Close)
	return first, hits
}

// hangingServer never answers; it releases when the test ends.
func hangingServer(t *testing.T) *httptest.Server {
	t.Helper()
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		<-done
	}))
	t.Cleanup(func() {
		close(done)
		srv.Close()
	})
	return srv
}

func assertNoRedirectFollowed(t *testing.T, err error, hits *atomic.Int32) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error for a redirect, got nil")
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("redirect target received %d requests, want 0", n)
	}
}

func TestKeycloak_DoesNotFollowRedirect(t *testing.T) {
	for name, hc := range map[string]*http.Client{"default": nil, "supplied": {}} {
		t.Run(name, func(t *testing.T) {
			first, hits := redirectPair(t)
			p := NewKeycloakTokenProvider(first.URL, "id", "secret", nil, hc)
			_, err := p.GetToken(context.Background(), TokenRequest{})
			assertNoRedirectFollowed(t, err, hits)
		})
	}
}

func TestOIDC_DiscoveryDoesNotFollowRedirect(t *testing.T) {
	for name, hc := range map[string]*http.Client{"default": nil, "supplied": {}} {
		t.Run(name, func(t *testing.T) {
			first, hits := redirectPair(t)
			p := must(NewOIDCTokenProvider(first.URL, "id", "secret", nil, hc))
			_, err := p.GetToken(context.Background(), TokenRequest{})
			assertNoRedirectFollowed(t, err, hits)
		})
	}
}

func TestOIDC_TokenEndpointDoesNotFollowRedirect(t *testing.T) {
	for name, hc := range map[string]*http.Client{"default": nil, "supplied": {}} {
		t.Run(name, func(t *testing.T) {
			redirecting, hits := redirectPair(t)
			idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"token_endpoint":"` + redirecting.URL + `/token"}`))
			}))
			t.Cleanup(idp.Close)
			p := must(NewOIDCTokenProvider(idp.URL, "id", "secret", nil, hc))
			_, err := p.GetToken(context.Background(), TokenRequest{})
			assertNoRedirectFollowed(t, err, hits)
		})
	}
}

func TestAzureMsi_DoesNotFollowRedirect(t *testing.T) {
	for name, opts := range map[string][]AzureMsiOption{
		"default":  nil,
		"supplied": {WithAzureMsiHTTPClient(&http.Client{})},
	} {
		t.Run(name, func(t *testing.T) {
			first, hits := redirectPair(t)
			p := must(NewAzureMsiTokenProvider("https://edelbyte.io", "", opts...))
			p.baseURL = first.URL
			_, err := p.GetToken(context.Background(), TokenRequest{})
			assertNoRedirectFollowed(t, err, hits)
		})
	}
}

func TestOrgServiceSharedSecret_DoesNotFollowRedirect(t *testing.T) {
	for name, hc := range map[string]*http.Client{"default": nil, "supplied": {}} {
		t.Run(name, func(t *testing.T) {
			first, hits := redirectPair(t)
			p, err := NewOrgServiceSharedSecretTokenProvider(OrgServiceSharedSecretConfig{
				Endpoint:               first.URL + "/v1/auth/token",
				ServiceAccountID:       "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60",
				SharedSecret:           "sat_s3cret",
				HTTPClient:             hc,
				Logger:                 quietLogger(),
				allowPlaintextLoopback: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = p.GetToken(context.Background(), TokenRequest{})
			assertNoRedirectFollowed(t, err, hits)
		})
	}
}

func TestOrgServiceAssertion_DoesNotFollowRedirect(t *testing.T) {
	f := loadAssertionFixture(t)
	for name, hc := range map[string]*http.Client{"default": nil, "supplied": {}} {
		t.Run(name, func(t *testing.T) {
			first, hits := redirectPair(t)
			p, err := NewOrgServiceAssertionTokenProvider(OrgServiceAssertionConfig{
				Endpoint:               first.URL + "/v1/auth/token",
				STSIssuer:              "https://sts.svc.example.cloud/auth/aws/eu-central-1",
				ServiceAccountID:       "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60",
				RequestCredential:      "sat_tier1",
				Kid:                    "key_1",
				PrivateKeyPEM:          f.TestPrivateKeyPEM,
				HTTPClient:             hc,
				Logger:                 quietLogger(),
				allowPlaintextLoopback: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = p.GetToken(context.Background(), TokenRequest{})
			assertNoRedirectFollowed(t, err, hits)
		})
	}
}

// A default client carries the 10 s bound; a supplied client's own timeout is kept, and a
// supplied client with none gets the bound. The caller's client is never mutated.
func TestProviders_DefaultTimeoutBound(t *testing.T) {
	supplied := &http.Client{}
	cases := map[string]*http.Client{
		"keycloak default":  NewKeycloakTokenProvider("http://x", "i", "s", nil, nil).httpClient,
		"keycloak supplied": NewKeycloakTokenProvider("http://x", "i", "s", nil, supplied).httpClient,
		"oidc default":      must(NewOIDCTokenProvider("https://x", "i", "s", nil, nil)).httpClient,
		"oidc supplied":     must(NewOIDCTokenProvider("https://x", "i", "s", nil, supplied)).httpClient,
		"msi default":       must(NewAzureMsiTokenProvider("r", "")).httpClient,
		"msi supplied":      must(NewAzureMsiTokenProvider("r", "", WithAzureMsiHTTPClient(supplied))).httpClient,
	}
	for name, hc := range cases {
		if hc.Timeout != DefaultDiscoveryTimeout {
			t.Errorf("%s: Timeout = %v, want %v", name, hc.Timeout, DefaultDiscoveryTimeout)
		}
		if hc.CheckRedirect == nil {
			t.Errorf("%s: CheckRedirect is nil", name)
		}
	}
	if supplied.Timeout != 0 || supplied.CheckRedirect != nil {
		t.Error("the caller's client was mutated")
	}
}

func TestProviders_SuppliedTimeoutKeptAndEnforced(t *testing.T) {
	srv := hangingServer(t)
	hc := &http.Client{Timeout: 100 * time.Millisecond}
	start := time.Now()

	p := NewKeycloakTokenProvider(srv.URL, "i", "s", nil, hc)
	if _, err := p.GetToken(context.Background(), TokenRequest{}); err == nil {
		t.Fatal("expected a timeout error")
	}
	m := must(NewAzureMsiTokenProvider("r", "", WithAzureMsiHTTPClient(hc)))
	m.baseURL = srv.URL
	if _, err := m.GetToken(context.Background(), TokenRequest{}); err == nil {
		t.Fatal("expected a timeout error")
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("a hanging server was not cut at the supplied bound")
	}
}
