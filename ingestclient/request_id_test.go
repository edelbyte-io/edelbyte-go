package ingestclient

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/ingest/source"
)

// wantIDs checks the ids of a failed call: a fresh request id (not the source id), the source id, and Error() ending
// with the request id.
func wantIDs(t *testing.T, err error, src source.IngestionSource) *IngestError {
	t.Helper()
	var ie *IngestError
	if !errors.As(err, &ie) {
		t.Fatalf("err = %v, want *IngestError", err)
	}
	tail, ok := strings.CutPrefix(ie.RequestID, clientRequestIDPrefix+";")
	if id, perr := uuid.Parse(tail); !ok || perr != nil || id == src.SourceID() {
		t.Fatalf("RequestID = %q, want %s;<fresh uuid>", ie.RequestID, clientRequestIDPrefix)
	}
	if ie.SourceID != src.SourceID().String() {
		t.Fatalf("SourceID = %q, want %q", ie.SourceID, src.SourceID())
	}
	if !strings.HasSuffix(ie.Error(), "(request_id="+ie.RequestID+")") {
		t.Fatalf("Error() = %q, want it to end with the request id", ie.Error())
	}
	return ie
}

func TestIngestNon2xxCarriesRequestAndSourceID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(srv.Close)
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	src := csvSource()
	ie := wantIDs(t, errOf(c.IngestStream(context.Background(), "db", "T", src, IngestOptions{})), src)
	if ie.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", ie.StatusCode, http.StatusBadGateway)
	}

}

func TestIngestErrorBodyCarriesRequestID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("no such table"))
	}))
	t.Cleanup(srv.Close)
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	src := csvSource()
	ie := wantIDs(t, errOf(c.IngestStream(context.Background(), "db", "T", src, IngestOptions{})), src)
	if ie.Message != "no such table" {
		t.Fatalf("message = %q, want the body", ie.Message)
	}
}

func TestIngestTransportFailureCarriesRequestID(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	c, err := NewDirectIngestClient("http://"+addr, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	src := csvSource()
	ie := wantIDs(t, errOf(c.IngestStream(context.Background(), "db", "T", src, IngestOptions{})), src)
	if ie.StatusCode != 0 {
		t.Fatalf("status = %d, want 0", ie.StatusCode)
	}
}

func TestIngestDeadlineCarriesRequestID(t *testing.T) {
	srv, _ := holdingServer(t, holdTime)
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true), WithIngestTimeout(shortDeadline))
	if err != nil {
		t.Fatal(err)
	}

	src := csvSource()
	_, err = c.IngestStream(backstopCtx(t), "db", "T", src, IngestOptions{})

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want a deadline error", err)
	}
	wantIDs(t, err, src)
}

func TestIngestUnreadableErrorBodyCarriesRequestID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(srv.Close)
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	src := csvSource()
	ie := wantIDs(t, errOf(c.IngestStream(backstopCtx(t), "db", "T", src, IngestOptions{})), src)
	if ie.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", ie.StatusCode, http.StatusInternalServerError)
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, io.ErrClosedPipe }

// wantSourceOnly checks a failure before any request is sent: it names its source and carries no request id.
func wantSourceOnly(t *testing.T, err error, src source.IngestionSource) *IngestError {
	t.Helper()
	var ie *IngestError
	if !errors.As(err, &ie) {
		t.Fatalf("err = %v, want *IngestError", err)
	}
	if ie.RequestID != "" || strings.Contains(ie.Error(), "request_id=") {
		t.Fatalf("RequestID = %q, error %q: no request was sent, so there is no request id", ie.RequestID, ie.Error())
	}
	if ie.SourceID != src.SourceID().String() {
		t.Fatalf("SourceID = %q, want %q", ie.SourceID, src.SourceID())
	}
	return ie
}

func TestIngestUnreadableSourceCarriesSourceIDOnly(t *testing.T) {
	c, err := NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	src := source.NewStreamSource(failingReader{}, source.IngestionFormatCSV, source.SourceOptions{})
	ie := wantSourceOnly(t, errOf(c.IngestStream(context.Background(), "db", "T", src, IngestOptions{})), src)
	if !ie.local || ie.StatusCode != 0 || ie.Origin() != OriginClient || !strings.HasPrefix(ie.Message, rejectedPrefix) {
		t.Fatalf("got %+v, want a local refusal", ie)
	}
}

func TestIngestEmptyPayloadCarriesSourceIDOnly(t *testing.T) {
	c, err := NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	src := source.NewStreamSource(strings.NewReader(""), source.IngestionFormatCSV, source.SourceOptions{})
	ie := wantSourceOnly(t, errOf(c.IngestStream(context.Background(), "db", "T", src, IngestOptions{})), src)
	if ie.Message != "Ingest rejected: data payload is empty" {
		t.Fatalf("message = %q, want the unchanged rejection text", ie.Message)
	}
}
