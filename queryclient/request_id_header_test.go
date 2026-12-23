package queryclient

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// The request id goes out as x-client-request-id and under no other name.
func TestRequestIDSentOnlyAsXClientRequestID(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)

	_, _ = c.ExecuteQuery(backstopCtx(t), "db", "T", &ClientRequestProperties{ClientRequestID: "rid-only"})

	if v := got.Get("x-client-request-id"); v != "rid-only" {
		t.Fatalf("x-client-request-id = %q, want rid-only", v)
	}
	if v := got.Values("x-ms-client-request-id"); len(v) != 0 {
		t.Fatalf("x-ms-client-request-id = %q, want it not sent", v)
	}
}
