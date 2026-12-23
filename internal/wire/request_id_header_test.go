package wire

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

type staticBearer struct{}

func (staticBearer) BearerAuth(context.Context) (BearerAuth, error) {
	return BearerAuth{Token: "t"}, nil
}

// The request id goes out as x-client-request-id and under no other name.
func TestRequestIDSentOnlyAsXClientRequestID(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("null")) // a valid answer to both endpoints
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(srv.URL, staticBearer{})
	if err != nil {
		t.Fatal(err)
	}

	_, err = c.Query(context.Background(), &QueryRequest{Csl: "T"}, Headers{ClientRequestID: "rid-1"})
	if err != nil {
		t.Fatal(err)
	}
	if v := got.Get("x-client-request-id"); v != "rid-1" {
		t.Fatalf("x-client-request-id = %q, want rid-1", v)
	}
	if v := got.Values("x-ms-client-request-id"); len(v) != 0 {
		t.Fatalf("x-ms-client-request-id = %q, want it not sent", v)
	}

	got = nil
	_, err = c.Management(context.Background(), &ManagementRequest{Csl: ".show tables"}, Headers{ClientRequestID: "rid-2"})
	if err != nil {
		t.Fatal(err)
	}
	if v := got.Get("x-client-request-id"); v != "rid-2" {
		t.Fatalf("management x-client-request-id = %q, want rid-2", v)
	}
	if v := got.Values("x-ms-client-request-id"); len(v) != 0 {
		t.Fatalf("management x-ms-client-request-id = %q, want it not sent", v)
	}
}
