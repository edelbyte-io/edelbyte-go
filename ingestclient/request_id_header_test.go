package ingestclient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The request id goes out as x-client-request-id and under no other name.
func TestRequestIDSentOnlyAsXClientRequestID(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := c.IngestStream(context.Background(), "db", "T", csvSource(), IngestOptions{}); err != nil {
		t.Fatal(err)
	}

	if v := got.Get("x-client-request-id"); !strings.HasPrefix(v, clientRequestIDPrefix+";") {
		t.Fatalf("x-client-request-id = %q, want %s;<uuid>", v, clientRequestIDPrefix)
	}
	if v := got.Values("x-ms-client-request-id"); len(v) != 0 {
		t.Fatalf("x-ms-client-request-id = %q, want it not sent", v)
	}
}
