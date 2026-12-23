package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// Wires OIDCTokenProvider and AzureMsiTokenProvider through DefaultTokenManager to verify the
// manager's caching and pre-expiry background-refresh behavior actually engages for these two
// providers specifically — the shared DefaultTokenManager tests only ever exercise it with
// UserTokenProvider/StaticTokenProvider.

func TestDefaultTokenManager_WithOIDCTokenProvider_CachesLongLivedToken(t *testing.T) {
	var calls atomic.Int32
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/.well-known/openid-configuration" {
			_ = json.NewEncoder(w).Encode(map[string]string{"token_endpoint": server.URL + "/token"})
			return
		}
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "tok-1", "expires_in": 3600})
	}))
	defer server.Close()

	provider := must(NewOIDCTokenProvider(server.URL, "client", "secret", nil, server.Client()))
	manager := NewDefaultTokenManager(provider, NewInMemoryTokenCache())

	req := TokenRequest{Audience: "https://cluster.edelbyte.cloud"}
	t1, err := manager.GetToken(context.Background(), req)
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	t2, err := manager.GetToken(context.Background(), req)
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}

	if t1.Token != "tok-1" || t2.Token != "tok-1" {
		t.Errorf("Token = %q, %q, want tok-1 twice", t1.Token, t2.Token)
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("token endpoint called %d times, want 1", got)
	}
}

func TestDefaultTokenManager_WithOIDCTokenProvider_WaitsForRefreshPoint(t *testing.T) {
	var calls atomic.Int32
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/.well-known/openid-configuration" {
			_ = json.NewEncoder(w).Encode(map[string]string{"token_endpoint": server.URL + "/token"})
			return
		}
		n := calls.Add(1)
		body := map[string]any{"access_token": "tok", "expires_in": 200}
		if n > 1 {
			body["access_token"] = "tok-2"
		} else {
			body["access_token"] = "tok-1"
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	defer server.Close()

	provider := must(NewOIDCTokenProvider(server.URL, "client", "secret", nil, server.Client()))
	manager := NewDefaultTokenManager(provider, NewInMemoryTokenCache())

	req := TokenRequest{Audience: "https://cluster.edelbyte.cloud"}
	first, err := manager.GetToken(context.Background(), req)
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if first.Token != "tok-1" {
		t.Fatalf("Token = %q, want tok-1", first.Token)
	}

	// A 200 s token is due halfway through its usable life (40 s), not on the second call.
	second, err := manager.GetToken(context.Background(), req)
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if second.Token != "tok-1" {
		t.Errorf("Token = %q, want tok-1 (cached)", second.Token)
	}

	time.Sleep(100 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Errorf("token endpoint called %d times, want 1 (not due yet)", got)
	}
}

func TestDefaultTokenManager_WithAzureMsiTokenProvider_CachesLongLivedToken(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "tok-1"})
	}))
	defer server.Close()

	provider := must(NewAzureMsiTokenProvider("https://edelbyte.io", ""))
	provider.baseURL = server.URL
	manager := NewDefaultTokenManager(provider, NewInMemoryTokenCache())

	req := TokenRequest{Audience: "https://edelbyte.io"}
	t1, err := manager.GetToken(context.Background(), req)
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	t2, err := manager.GetToken(context.Background(), req)
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}

	if t1.Token != "tok-1" || t2.Token != "tok-1" {
		t.Errorf("Token = %q, %q, want tok-1 twice", t1.Token, t2.Token)
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("IMDS called %d times, want 1", got)
	}
}

func TestDefaultTokenManager_WithAzureMsiTokenProvider_WaitsForRefreshPoint(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		nearExpiry := time.Now().Add(200 * time.Second).Unix()
		token := "tok-1"
		if n > 1 {
			token = "tok-2"
		}
		_ = json.NewEncoder(w).Encode(map[string]string{
			"access_token": token,
			"expires_on":   strconv.FormatInt(nearExpiry, 10),
		})
	}))
	defer server.Close()

	provider := must(NewAzureMsiTokenProvider("https://edelbyte.io", ""))
	provider.baseURL = server.URL
	manager := NewDefaultTokenManager(provider, NewInMemoryTokenCache())

	req := TokenRequest{Audience: "https://edelbyte.io"}
	first, err := manager.GetToken(context.Background(), req)
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if first.Token != "tok-1" {
		t.Fatalf("Token = %q, want tok-1", first.Token)
	}

	// A 200 s token is due halfway through its usable life (40 s), not on the second call.
	second, err := manager.GetToken(context.Background(), req)
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if second.Token != "tok-1" {
		t.Errorf("Token = %q, want tok-1 (cached)", second.Token)
	}

	time.Sleep(100 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Errorf("IMDS called %d times, want 1 (not due yet)", got)
	}
}
