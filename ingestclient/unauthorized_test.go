package ingestclient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/ingest/source"
)

// invalidatingProvider counts Invalidate calls.
type invalidatingProvider struct {
	fixedSchemeTokenProvider
	invalidated atomic.Int32
}

func (p *invalidatingProvider) Invalidate(auth.TokenRequest) { p.invalidated.Add(1) }

// AUTH-9: a 401 drops the cached token so the next call fetches a new one; the call is not retried.
func TestIngestStream_UnauthorizedInvalidatesToken(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	p := &invalidatingProvider{fixedSchemeTokenProvider: fixedSchemeTokenProvider{token: "t"}}
	c, err := NewDirectIngestClient(srv.URL, WithTokenProvider(p))
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}

	src := source.NewStreamSource(strings.NewReader("a\n"), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := c.IngestStream(context.Background(), "db", "t", src, IngestOptions{}); err == nil {
		t.Fatal("IngestStream: want the 401")
	}
	if got := p.invalidated.Load(); got != 1 {
		t.Errorf("Invalidate calls = %d, want 1", got)
	}
	if got := hits.Load(); got != 1 {
		t.Errorf("requests = %d, want 1 (no retry)", got)
	}
}

// AUTH-9: a lookup answered 401 drops the cached token too; it is not retried.
func TestLookup_UnauthorizedInvalidatesToken(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	p := &invalidatingProvider{fixedSchemeTokenProvider: fixedSchemeTokenProvider{token: "t"}}
	c, err := NewDirectIngestClient(srv.URL, WithTokenProvider(p))
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}
	defer func() { _ = c.Close() }()

	if _, err := c.QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "T", IDs: []uuid.UUID{uuid.New()}}, 0); err == nil {
		t.Fatal("QueryIngestionStatus: want the 401")
	}
	if got := p.invalidated.Load(); got != 1 {
		t.Errorf("Invalidate calls = %d, want 1", got)
	}
	if got := hits.Load(); got != 1 {
		t.Errorf("requests = %d, want 1 (no retry)", got)
	}
}
