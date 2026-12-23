package ingestclient

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"

	"go.edelbyte.io/sdk/ingest/source"
)

// The request body is built without copying as it grows: a doubling buffer allocated about 4x
// the payload, and held up to 3x of it at its peak.
func TestIngestStream_BodyAllocatesAboutThePayload(t *testing.T) {
	const payloadBytes = 32 << 20
	payload := bytes.Repeat([]byte{0x1f}, payloadBytes)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := NewDirectIngestClient(srv.URL)
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}
	defer func() { _ = c.Close() }()

	// Declared gzip: sent unchanged, so the body holds the payload as is.
	src := source.NewStreamSource(bytes.NewReader(payload), source.IngestionFormatCSV,
		source.SourceOptions{Compression: source.CompressionGZip})
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, err := c.IngestStream(context.Background(), "db", "t", src, IngestOptions{}); err != nil {
		t.Fatalf("IngestStream: %v", err)
	}
	runtime.ReadMemStats(&after)

	allocated := after.TotalAlloc - before.TotalAlloc
	if limit := uint64(payloadBytes) * 3 / 2; allocated > limit {
		t.Errorf("allocated %d MiB for a %d MiB payload, want at most %d MiB",
			allocated>>20, payloadBytes>>20, limit>>20)
	}
}
