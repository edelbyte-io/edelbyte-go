package queryclient

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func errorServer(t *testing.T, status int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte("no such table"))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func wantQueryRequestID(t *testing.T, err error, id string) *QueryError {
	t.Helper()
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("err = %v, want *QueryError", err)
	}
	if qe.RequestID != id {
		t.Fatalf("RequestID = %q, want %q", qe.RequestID, id)
	}
	if !strings.HasSuffix(err.Error(), "(request_id="+id+")") {
		t.Fatalf("Error() = %q, want it to end with the request id", err.Error())
	}
	return qe
}

func TestServerErrorEnvelopeCarriesRequestID(t *testing.T) {
	c := newClient(t, errorServer(t, http.StatusBadRequest).URL)

	_, err := c.ExecuteQuery(backstopCtx(t), "db", "T", &ClientRequestProperties{ClientRequestID: "rid-query"})

	qe := wantQueryRequestID(t, err, "rid-query")
	if qe.StatusCode != http.StatusBadRequest || qe.Code != "BadRequest" {
		t.Fatalf("got %+v, want status 400 and code BadRequest", qe)
	}
}

func TestManagementServerErrorEnvelopeCarriesRequestID(t *testing.T) {
	c := newClient(t, errorServer(t, http.StatusForbidden).URL)

	_, err := c.ExecuteMgmt(backstopCtx(t), "db", ".show tables", &ClientRequestProperties{ClientRequestID: "rid-mgmt"})

	wantQueryRequestID(t, err, "rid-mgmt")
}

func TestStreamingServerErrorEnvelopeCarriesRequestID(t *testing.T) {
	c := newClient(t, errorServer(t, http.StatusBadRequest).URL)

	_, err := c.ExecuteQueryStreaming(backstopCtx(t), "db", "T", &ClientRequestProperties{ClientRequestID: "rid-stream"})

	wantQueryRequestID(t, err, "rid-stream")
}

func TestStreamingMidStreamErrorsCarryRequestID(t *testing.T) {
	cases := map[string]string{
		"completion with errors": `[{"FrameType":"DataSetHeader","Version":"v2.0"},` +
			`{"FrameType":"DataSetCompletion","HasErrors":true,"OneApiErrors":[{"error":{"code":"X","message":"bad"}}]}]`,
		"second header": `[{"FrameType":"DataSetHeader","Version":"v2.0"},{"FrameType":"DataSetHeader","Version":"v2.0"}]`,
		"unsupported":   `[{"FrameType":"DataSetHeader","Version":"v2.0"},{"FrameType":"TableHeader"}]`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
			}))
			t.Cleanup(srv.Close)
			c := newClient(t, srv.URL)
			res, err := c.ExecuteQueryStreaming(backstopCtx(t), "db", "T", &ClientRequestProperties{ClientRequestID: "rid-frame"})
			if err != nil {
				t.Fatalf("ExecuteQueryStreaming: %v", err)
			}
			defer func() { _ = res.Close() }()

			for err == nil {
				var more bool
				_, more, err = res.NextTable()
				if !more && err == nil {
					t.Fatal("stream ended without an error")
				}
			}

			wantQueryRequestID(t, err, "rid-frame")
		})
	}
}

func TestStreamingResetCarriesRequestID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		_, _ = w.Write([]byte(`[{"FrameType":"DataSetHeader","IsProgressive":false,"Version":"v2.0"},`))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)
	res, err := c.ExecuteQueryStreaming(backstopCtx(t), "db", "T", &ClientRequestProperties{ClientRequestID: "rid-reset"})
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	defer func() { _ = res.Close() }()

	_, _, err = res.NextTable()

	wantQueryRequestID(t, err, "rid-reset")
}
