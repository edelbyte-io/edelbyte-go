package e2e

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/ingestclient"
	"go.edelbyte.io/sdk/internal/transport/transporttest"
	"go.edelbyte.io/sdk/queryclient"
)

const (
	closers   = 16
	settleFor = 2 * time.Second
	pollEvery = 10 * time.Millisecond
)

// Closing a query and an ingest client side by side must not touch each other. The query client
// talks to the h2c probe, the ingest client (HTTP/1.1) to a server that counts open connections.
// Run with -race and without a cluster: go test -race -run TestCloseBothClients .
func TestCloseBothClients(t *testing.T) {
	p, err := transporttest.Start(transporttest.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	var ingestOpen atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		switch s {
		case http.StateNew:
			ingestOpen.Add(1)
		case http.StateClosed, http.StateHijacked:
			ingestOpen.Add(-1)
		}
	}
	srv.Start()
	defer srv.Close()

	// The SDK clones http.DefaultTransport, so the query client inherits h2c from it.
	dt := http.DefaultTransport.(*http.Transport)
	saved := dt.Protocols
	dt.Protocols = new(http.Protocols)
	dt.Protocols.SetUnencryptedHTTP2(true)
	qc, err := queryclient.New(p.URL(), queryclient.WithTrustAll(true))
	dt.Protocols = saved
	if err != nil {
		t.Fatal(err)
	}
	ic, err := ingestclient.NewDirectIngestClient(srv.URL, ingestclient.WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	// The probe's empty body fails query decoding; only the connection matters.
	_, _ = qc.ExecuteQuery(context.Background(), testDB(), "print 1", nil)
	if _, err := ic.IngestStream(context.Background(), testDB(), "T", source.NewStreamSource(strings.NewReader("a\n"), source.IngestionFormatCSV, source.SourceOptions{}), ingestclient.IngestOptions{}); err != nil {
		t.Fatal(err)
	}
	if p.Open() != 1 || ingestOpen.Load() != 1 {
		t.Fatalf("open: query %d, ingest %d; want 1 each", p.Open(), ingestOpen.Load())
	}

	var wg sync.WaitGroup
	for range closers {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := qc.Close(); err != nil {
				t.Errorf("query close: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			if err := ic.Close(); err != nil {
				t.Errorf("ingest close: %v", err)
			}
		}()
	}
	wg.Wait()

	for end := time.Now().Add(settleFor); p.Open() != 0 || ingestOpen.Load() != 0; time.Sleep(pollEvery) {
		if time.Now().After(end) {
			t.Fatalf("open: query %d, ingest %d; want 0", p.Open(), ingestOpen.Load())
		}
	}
}
