package e2e

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/ingestclient"
	"go.edelbyte.io/sdk/queryclient"
)

const (
	keycloakRealm        = "keycloaktcdemo"
	keycloakClientID     = "product-service"
	keycloakClientSecret = "clienT-sEcR@7"
)

// keycloakURL holds the auth server base URL for the shared container.
// Empty string means Docker was unavailable and all Keycloak tests are skipped.
var keycloakURL string

// TestMain starts one Keycloak container for the entire auth test suite,
// then tears it down after all tests complete.
func TestMain(m *testing.M) {
	ctx := context.Background()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "quay.io/keycloak/keycloak:25.0",
			Cmd:          []string{"start-dev", "--import-realm"},
			ExposedPorts: []string{"8080/tcp"},
			Env: map[string]string{
				"KC_BOOTSTRAP_ADMIN_USERNAME": "admin",
				"KC_BOOTSTRAP_ADMIN_PASSWORD": "admin",
			},
			Files: []testcontainers.ContainerFile{{
				HostFilePath:      "testdata/product-service.json",
				ContainerFilePath: "/opt/keycloak/data/import/product-service.json",
				FileMode:          0o644,
			}},
			WaitingFor: wait.ForHTTP("/realms/" + keycloakRealm).WithPort("8080/tcp").WithStartupTimeout(2 * time.Minute),
		},
		Started: true,
	})
	if err == nil {
		host, herr := container.Host(ctx)
		port, perr := container.MappedPort(ctx, "8080/tcp")
		if herr == nil && perr == nil {
			keycloakURL = "http://" + host + ":" + port.Port()
		}
	}

	code := m.Run()

	if container != nil {
		_ = container.Terminate(ctx)
	}
	os.Exit(code)
}

// requireKeycloak skips the test when the container was not available.
func requireKeycloak(t *testing.T) string {
	t.Helper()
	if keycloakURL == "" {
		t.Skip("keycloak container unavailable — skipping")
	}
	return keycloakURL
}

type kcTokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int64  `json:"expires_in"`
}

// fetchKeycloakToken calls the Keycloak token endpoint and returns an AccessToken.
func fetchKeycloakToken(ctx context.Context, authServerURL string) (auth.AccessToken, error) {
	tokenURL := authServerURL + "/realms/" + keycloakRealm + "/protocol/openid-connect/token"
	resp, err := http.PostForm(tokenURL, url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {keycloakClientID},
		"client_secret": {keycloakClientSecret},
	})
	if err != nil {
		return auth.AccessToken{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)

	var kc kcTokenResponse
	if err := json.Unmarshal(body, &kc); err != nil {
		return auth.AccessToken{}, err
	}
	expiresAt := time.Now().Add(time.Duration(kc.ExpiresIn) * time.Second)
	return auth.AccessToken{Token: kc.AccessToken, ExpiresAt: &expiresAt}, nil
}

func TestKeycloak_IssuesValidNonExpiredToken(t *testing.T) {
	authServerURL := requireKeycloak(t)

	provider := auth.NewUserTokenProvider("keycloak", func(ctx context.Context, req auth.TokenRequest) (auth.AccessToken, error) {
		return fetchKeycloakToken(ctx, authServerURL)
	})

	tok, err := provider.GetToken(context.Background(), auth.TokenRequest{Audience: authServerURL})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if strings.TrimSpace(tok.Token) == "" {
		t.Fatal("token must not be blank")
	}
	// Check raw expiry without the SDK's 2-minute skew buffer — the Keycloak test
	// realm uses a 15-second token lifetime which IsExpired() would always reject.
	if tok.ExpiresAt != nil && !tok.ExpiresAt.After(time.Now()) {
		t.Fatalf("token already past its expiry: ExpiresAt=%v Now=%v", tok.ExpiresAt, time.Now())
	}
}

func TestKeycloak_ConsecutiveCallsReturnDistinctTokens(t *testing.T) {
	authServerURL := requireKeycloak(t)

	provider := auth.NewUserTokenProvider("keycloak", func(ctx context.Context, req auth.TokenRequest) (auth.AccessToken, error) {
		return fetchKeycloakToken(ctx, authServerURL)
	})

	t1, err := provider.GetToken(context.Background(), auth.TokenRequest{Audience: authServerURL})
	if err != nil {
		t.Fatalf("first GetToken: %v", err)
	}
	t2, err := provider.GetToken(context.Background(), auth.TokenRequest{Audience: authServerURL})
	if err != nil {
		t.Fatalf("second GetToken: %v", err)
	}
	// UserTokenProvider has no cache — each call invokes the supplier;
	// each KC client_credentials response issues a JWT with a unique jti.
	if t1.Token == t2.Token {
		t.Fatal("expected distinct tokens from consecutive calls (no caching in UserTokenProvider)")
	}
}

func TestKeycloak_IngestClientSendsBearerToken(t *testing.T) {
	authServerURL := requireKeycloak(t)

	provider := auth.NewUserTokenProvider("keycloak", func(ctx context.Context, req auth.TokenRequest) (auth.AccessToken, error) {
		return fetchKeycloakToken(ctx, authServerURL)
	})

	var capturedAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedAuth = r.Header.Get("Authorization")
		http.Error(w, "mock", http.StatusBadRequest)
	}))
	defer srv.Close()

	c, err := ingestclient.NewDirectIngestClient(srv.URL, ingestclient.WithTokenProvider(provider))
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}

	_, _ = c.IngestStream(context.Background(), testDB(), "t",
		source.NewStreamSource(strings.NewReader(`[{"id":1}]`), source.IngestionFormatJSON, source.SourceOptions{}), ingestclient.IngestOptions{})

	if !strings.HasPrefix(capturedAuth, "Bearer ") {
		t.Fatalf("Authorization header missing or not Bearer: %q", capturedAuth)
	}
	if strings.TrimPrefix(capturedAuth, "Bearer ") == "" {
		t.Fatal("bearer token must not be blank")
	}
}

// TestKeycloak_OIDCTokenProvider_DiscoversAndAcquiresAToken exercises the real
// auth.OIDCTokenProvider (not the hand-rolled fetchKeycloakToken helper used by the tests above)
// against the same live Keycloak realm, including its OIDC discovery request
// ({issuer}/.well-known/openid-configuration).
func TestKeycloak_OIDCTokenProvider_DiscoversAndAcquiresAToken(t *testing.T) {
	authServerURL := requireKeycloak(t)
	issuerURL := authServerURL + "/realms/" + keycloakRealm

	provider, err := auth.NewOIDCTokenProvider(issuerURL, keycloakClientID, keycloakClientSecret, nil, nil)
	if err != nil {
		t.Fatalf("NewOIDCTokenProvider: %v", err)
	}

	tok, err := provider.GetToken(context.Background(), auth.TokenRequest{Audience: issuerURL})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if strings.TrimSpace(tok.Token) == "" {
		t.Fatal("token must not be blank")
	}
	if tok.ExpiresAt != nil && !tok.ExpiresAt.After(time.Now()) {
		t.Fatalf("token already past its expiry: ExpiresAt=%v Now=%v", tok.ExpiresAt, time.Now())
	}
}

// TestKeycloak_OIDCTokenProvider_CachesUntilInvalidated proves the provider's cache against a
// real IdP: Keycloak issues a distinct token per request, so an unchanged token was not refetched.
func TestKeycloak_OIDCTokenProvider_CachesUntilInvalidated(t *testing.T) {
	authServerURL := requireKeycloak(t)
	issuerURL := authServerURL + "/realms/" + keycloakRealm
	provider, err := auth.NewOIDCTokenProvider(issuerURL, keycloakClientID, keycloakClientSecret, nil, nil)
	if err != nil {
		t.Fatalf("NewOIDCTokenProvider: %v", err)
	}
	defer func() { _ = provider.Close() }()

	first, err := provider.GetToken(context.Background(), auth.TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	for range 4 {
		tok, err := provider.GetToken(context.Background(), auth.TokenRequest{})
		if err != nil {
			t.Fatalf("GetToken: %v", err)
		}
		if tok.Token != first.Token {
			t.Fatal("token changed between calls: the provider refetched instead of caching")
		}
	}

	// A 401 makes the clients call Invalidate; the next call must fetch a new token.
	provider.Invalidate(auth.TokenRequest{})
	next, err := provider.GetToken(context.Background(), auth.TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if next.Token == first.Token {
		t.Error("token unchanged after Invalidate")
	}
}

// TestKeycloak_OIDCTokenProvider_IngestClientSendsBearerToken wires auth.OIDCTokenProvider
// (rather than the hand-rolled UserTokenProvider used by TestKeycloak_IngestClientSendsBearerToken)
// through DirectIngestClient end-to-end against the live Keycloak realm.
func TestKeycloak_OIDCTokenProvider_IngestClientSendsBearerToken(t *testing.T) {
	authServerURL := requireKeycloak(t)
	issuerURL := authServerURL + "/realms/" + keycloakRealm
	provider, err := auth.NewOIDCTokenProvider(issuerURL, keycloakClientID, keycloakClientSecret, nil, nil)
	if err != nil {
		t.Fatalf("NewOIDCTokenProvider: %v", err)
	}

	var capturedAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedAuth = r.Header.Get("Authorization")
		http.Error(w, "mock", http.StatusBadRequest)
	}))
	defer srv.Close()

	c, err := ingestclient.NewDirectIngestClient(srv.URL, ingestclient.WithTokenProvider(provider))
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}

	_, _ = c.IngestStream(context.Background(), testDB(), "t",
		source.NewStreamSource(strings.NewReader(`[{"id":1}]`), source.IngestionFormatJSON, source.SourceOptions{}), ingestclient.IngestOptions{})

	if !strings.HasPrefix(capturedAuth, "Bearer ") {
		t.Fatalf("Authorization header missing or not Bearer: %q", capturedAuth)
	}
	if strings.TrimPrefix(capturedAuth, "Bearer ") == "" {
		t.Fatal("bearer token must not be blank")
	}
}

func TestKeycloak_QueryClientSendsBearerToken(t *testing.T) {
	authServerURL := requireKeycloak(t)

	provider := auth.NewUserTokenProvider("keycloak", func(ctx context.Context, req auth.TokenRequest) (auth.AccessToken, error) {
		return fetchKeycloakToken(ctx, authServerURL)
	})

	var capturedAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedAuth = r.Header.Get("Authorization")
		http.Error(w, `{"error":{"code":"test","message":"mock"}}`, http.StatusBadRequest)
	}))
	defer srv.Close()

	qc, err := queryclient.New(srv.URL, queryclient.WithTokenProvider(provider))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	_, _ = qc.ExecuteQuery(context.Background(), testDB(), "test", nil)

	if !strings.HasPrefix(capturedAuth, "Bearer ") {
		t.Fatalf("Authorization header missing or not Bearer: %q", capturedAuth)
	}
	if strings.TrimPrefix(capturedAuth, "Bearer ") == "" {
		t.Fatal("bearer token must not be blank")
	}
}
