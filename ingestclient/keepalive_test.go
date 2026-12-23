package ingestclient

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/internal/transport/transporttest"
)

const (
	callBudget = 30 * time.Second
	table      = "T"
	row        = "a,b\n"
)

func csv() source.IngestionSource {
	return source.NewStreamSource(strings.NewReader(row), source.IngestionFormatCSV, source.SourceOptions{})
}

func TestKEEPALIVE4_IngestIsHTTP11Only(t *testing.T) {
	var mu sync.Mutex
	var offered []string
	var seen bool

	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	s.EnableHTTP2 = true
	s.TLS = &tls.Config{GetConfigForClient: func(h *tls.ClientHelloInfo) (*tls.Config, error) {
		mu.Lock()
		offered, seen = h.SupportedProtos, true
		mu.Unlock()

		return nil, nil
	}}
	s.StartTLS()
	defer s.Close()

	c, err := NewDirectIngestClient(s.URL, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}
	tr := c.http.Transport.(*http.Transport)
	tr.TLSClientConfig = &tls.Config{RootCAs: x509.NewCertPool()}
	tr.TLSClientConfig.RootCAs.AddCert(s.Certificate())

	_, _ = c.IngestStream(context.Background(), "db", table, csv(), IngestOptions{})

	mu.Lock()
	defer mu.Unlock()
	if !seen {
		t.Fatal("no TLS handshake reached the server")
	}
	if slices.Contains(offered, "h2") {
		t.Fatalf("ALPN offered = %v, want no h2", offered)
	}
	if tr.HTTP2 != nil {
		t.Fatal("ingest transport carries HTTP/2 ping settings")
	}
}

func TestKEEPALIVE6_SuppliedClientUntouched(t *testing.T) {
	tr := &http.Transport{}
	hc := &http.Client{Transport: tr}

	c, err := NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true), WithHTTPClient(hc))
	if err != nil {
		t.Fatal(err)
	}

	if c.http != hc || hc.Transport != tr {
		t.Fatal("supplied client was replaced")
	}
	if tr.HTTP2 != nil || tr.Protocols != nil || tr.IdleConnTimeout != 0 || tr.ForceAttemptHTTP2 {
		t.Fatalf("supplied transport was modified: %+v", tr)
	}
}

func TestKEEPALIVE11_RequestNotReplayed(t *testing.T) {
	d, err := transporttest.StartDropper()
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	c, err := NewDirectIngestClient(d.URL(), WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), callBudget)
	defer cancel()

	if _, err := c.IngestStream(ctx, "db", table, csv(), IngestOptions{}); err == nil {
		t.Fatal("call succeeded, want transport error")
	}
	if n := d.Requests(); n != 1 {
		t.Fatalf("requests received = %d, want 1", n)
	}
}

func TestKEEPALIVE11_NotReplayedOnReusedConnection(t *testing.T) {
	d, err := transporttest.StartDropperAfterFirst()
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	c, err := NewDirectIngestClient(d.URL(), WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), callBudget)
	defer cancel()

	_, _ = c.IngestStream(ctx, "db", table, csv(), IngestOptions{}) // warms the pool: the server answers and keeps the connection
	if _, err := c.IngestStream(ctx, "db", table, csv(), IngestOptions{}); err == nil {
		t.Fatal("second call succeeded, want transport error")
	}
	if n := d.Requests(); n != 2 {
		t.Fatalf("requests received = %d, want 2 (no replay)", n)
	}
	if n := d.Conns(); n != 1 {
		t.Fatalf("connections accepted = %d, want 1 (the second call must reuse the pooled connection)", n)
	}
}

// Over cleartext the ingest client speaks HTTP/1.1: the server sees a request line, no HTTP/2 preface.
func TestKEEPALIVE4_IngestSendsNoHTTP2Preface(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	first := make(chan string, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		line, _ := bufio.NewReader(c).ReadString('\n')
		first <- line
	}()

	c, err := NewDirectIngestClient("http://"+ln.Addr().String(), WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _ = c.IngestStream(ctx, "db", table, csv(), IngestOptions{})

	if line := <-first; !strings.HasPrefix(line, "POST ") || !strings.HasSuffix(strings.TrimSpace(line), "HTTP/1.1") {
		t.Fatalf("first line = %q, want an HTTP/1.1 POST (no HTTP/2 preface)", line)
	}
}

func TestRedirectsNotFollowed(t *testing.T) {
	var hits int
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits++ }))
	defer target.Close()
	origin := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusFound))
	defer origin.Close()

	c, err := NewDirectIngestClient(origin.URL, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}

	resp, err := c.http.Post(origin.URL, "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusFound || hits != 0 {
		t.Fatalf("status %d, redirect target hit %d times", resp.StatusCode, hits)
	}
}

// DB-9 for ingest: one client carries 200 ingests over 50 databases without crossing them, and the
// connections of one burst serve the next.
func TestBurstsOverManyDatabasesNeverCrossAndReuseConnections(t *testing.T) {
	const calls, databases, maxNewConns = 200, 50, 100
	var mu sync.Mutex
	var seen [][2]string
	var arrived int
	gate := make(chan struct{})
	var conns atomic.Int32
	stop := make(chan struct{})

	// Every handler waits for the whole burst, so the burst holds `calls` connections at once. A failed call or the
	// end of the test frees them, so a failure is reported instead of hanging the server's Close.
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mr, err := r.MultipartReader()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		part, _ := mr.NextPart()
		raw, _ := io.ReadAll(part)
		var p struct {
			Database string `json:"database"`
			Table    string `json:"table"`
		}
		_ = json.Unmarshal(raw, &p)

		mu.Lock()
		seen = append(seen, [2]string{p.Database, p.Table})
		arrived++
		g := gate
		if arrived == calls {
			close(g)
		}
		mu.Unlock()
		select {
		case <-g:
		case <-r.Context().Done():
		case <-stop:
		}
	}))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	defer close(stop)

	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	burst := func() {
		mu.Lock()
		arrived, gate = 0, make(chan struct{})
		mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), callBudget)
		defer cancel()
		var wg sync.WaitGroup
		errs := make(chan error, calls)
		for i := range calls {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := c.IngestStream(ctx, fmt.Sprintf("db%d", i%databases), fmt.Sprintf("t%d", i),
					csv(), IngestOptions{})
				errs <- err
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
	}

	burst()
	opened := conns.Load()
	burst()

	for _, nt := range seen {
		var i int
		if _, err := fmt.Sscanf(nt[1], "t%d", &i); err != nil || nt[0] != fmt.Sprintf("db%d", i%databases) {
			t.Fatalf("table %q went to database %q", nt[1], nt[0])
		}
	}
	if second := conns.Load() - opened; second > maxNewConns {
		t.Fatalf("the second burst opened %d connections, want at most %d", second, maxNewConns)
	}
}
