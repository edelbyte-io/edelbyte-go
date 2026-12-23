package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newTestAzureMsiProvider(t *testing.T, resource, clientID string, handler http.HandlerFunc) *AzureMsiTokenProvider {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	p := must(NewAzureMsiTokenProvider(resource, clientID))
	p.baseURL = server.URL
	return p
}

func TestAzureMsiTokenProvider_SystemAssignedIdentity(t *testing.T) {
	var gotMetadataHeader, gotQuery string
	provider := newTestAzureMsiProvider(t, "https://edelbyte.io", "", func(w http.ResponseWriter, r *http.Request) {
		gotMetadataHeader = r.Header.Get("Metadata")
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"access_token": "eyJ.token",
			"expires_on":   "1893456000",
		})
	})

	token, err := provider.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if token.Token != "eyJ.token" {
		t.Errorf("Token = %q, want eyJ.token", token.Token)
	}
	if token.ExpiresAt == nil || !token.ExpiresAt.Equal(time.Unix(1893456000, 0).UTC()) {
		t.Errorf("ExpiresAt = %v, want 1893456000", token.ExpiresAt)
	}
	if gotMetadataHeader != "true" {
		t.Errorf("Metadata header = %q, want true", gotMetadataHeader)
	}
	if strings.Contains(gotQuery, "client_id") {
		t.Errorf("query = %q, should not contain client_id for system-assigned identity", gotQuery)
	}
}

func TestAzureMsiTokenProvider_UserAssignedIdentity(t *testing.T) {
	var gotQuery string
	provider := newTestAzureMsiProvider(t, "https://edelbyte.io", "11111111-2222-3333-4444-555555555555",
		func(w http.ResponseWriter, r *http.Request) {
			gotQuery = r.URL.RawQuery
			_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "tok"})
		})

	if _, err := provider.GetToken(context.Background(), TokenRequest{}); err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if !strings.Contains(gotQuery, "client_id=11111111-2222-3333-4444-555555555555") {
		t.Errorf("query = %q, want client_id present", gotQuery)
	}
}

func TestAzureMsiTokenProvider_NumericExpiresOnIsCoerced(t *testing.T) {
	provider := newTestAzureMsiProvider(t, "https://edelbyte.io", "", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"access_token":"tok","expires_on":1893456000}`))
	})

	token, err := provider.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if token.ExpiresAt == nil || !token.ExpiresAt.Equal(time.Unix(1893456000, 0).UTC()) {
		t.Errorf("ExpiresAt = %v, want 1893456000", token.ExpiresAt)
	}
}

func TestAzureMsiTokenProvider_UsesADialTimeout(t *testing.T) {
	provider := must(NewAzureMsiTokenProvider("https://edelbyte.io", ""))
	if provider.httpClient.Timeout == 0 {
		t.Error("httpClient.Timeout must be set — an unbounded IMDS request can hang forever")
	}
	transport, ok := provider.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("httpClient.Transport = %T, want *http.Transport", provider.httpClient.Transport)
	}
	if transport.Proxy != nil {
		t.Error("transport.Proxy must be nil — IMDS must never be proxied")
	}
	if transport.DialContext == nil {
		t.Error("transport.DialContext must be inherited from http.DefaultTransport, not a bare &http.Transport{}")
	}
}

func TestAzureMsiTokenProvider_MissingExpiresOnIsAssumed(t *testing.T) {
	provider := newTestAzureMsiProvider(t, "https://edelbyte.io", "", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "tok"})
	})

	token, err := provider.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	if token.ExpiresAt == nil || time.Until(*token.ExpiresAt) > assumedLifetime {
		t.Errorf("ExpiresAt = %v, want within %v", token.ExpiresAt, assumedLifetime)
	}
}

func TestAzureMsiTokenProvider_NonSuccessStatusReturnsError(t *testing.T) {
	provider := newTestAzureMsiProvider(t, "https://edelbyte.io", "", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"bad_request"}`))
	})

	if _, err := provider.GetToken(context.Background(), TokenRequest{}); err == nil {
		t.Fatal("expected an error for a non-2xx response")
	}
}

func TestAzureMsiTokenProvider_MissingAccessTokenReturnsError(t *testing.T) {
	provider := newTestAzureMsiProvider(t, "https://edelbyte.io", "", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{})
	})

	if _, err := provider.GetToken(context.Background(), TokenRequest{}); err == nil {
		t.Fatal("expected an error for a response missing access_token")
	}
}

func TestAzureMsiTokenProvider_UnparseableJSONReturnsError(t *testing.T) {
	provider := newTestAzureMsiProvider(t, "https://edelbyte.io", "", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("not json"))
	})

	if _, err := provider.GetToken(context.Background(), TokenRequest{}); err == nil {
		t.Fatal("expected an error for unparseable JSON")
	}
}

func TestAzureMsiTokenProvider_CacheKeyForIncludesResourceAndClientID(t *testing.T) {
	provider := must(NewAzureMsiTokenProvider("https://edelbyte.io", "cid"))
	key := provider.CacheKeyFor(TokenRequest{})
	if key.Provider != "azure-msi" || key.ClientID != "cid" || key.Audience != "https://edelbyte.io" {
		t.Errorf("CacheKeyFor = %+v, unexpected", key)
	}
}
