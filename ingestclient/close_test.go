package ingestclient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/transport"
	"go.edelbyte.io/sdk/internal/transport/transporttest"
)

const (
	closeDeadline = time.Second
	closeObserve  = 500 * time.Millisecond
	closeCalls    = 16
	heldRequest   = 8 * time.Second
	pollEvery     = 10 * time.Millisecond
)

var _ io.Closer = (*DirectIngestClient)(nil)

func startProbe(t *testing.T, hold time.Duration) *transporttest.Probe {
	t.Helper()

	p, err := transporttest.Start(transporttest.Options{HoldResponse: hold})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)

	return p
}

// h2c lets a transport talk to the probe, which speaks cleartext HTTP/2 only.
func h2c(tr *http.Transport) {
	tr.Protocols = new(http.Protocols)
	tr.Protocols.SetUnencryptedHTTP2(true)
}

func probeClient(t *testing.T, p *transporttest.Probe) *DirectIngestClient {
	t.Helper()

	c, err := NewDirectIngestClient(p.URL(), WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}
	h2c(c.http.Transport.(*http.Transport))

	return c
}

func eventually(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()

	end := time.Now().Add(d)
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("%s: not true within %v", what, d)
		}
		time.Sleep(pollEvery)
	}
}

func upload(c *DirectIngestClient) error {
	return errOf(c.IngestStream(context.Background(), "db", table, csv(), IngestOptions{}))
}

func TestCLOSE1_CloseEndsTheIdleConnection(t *testing.T) {
	p := startProbe(t, 0)
	c := probeClient(t, p)

	if err := upload(c); err != nil {
		t.Fatal(err)
	}
	if p.Open() != 1 {
		t.Fatalf("open = %d after one upload, want 1", p.Open())
	}

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	eventually(t, "probe sees the connection end", closeDeadline, func() bool { return p.Open() == 0 })
}

func TestCLOSE2_SuppliedClientIsLeftUntouched(t *testing.T) {
	p := startProbe(t, 0)
	tr := transport.Ingest()
	h2c(tr)
	hc := &http.Client{Transport: tr}
	c, err := NewDirectIngestClient(p.URL(), WithTrustAll(true), WithHTTPClient(hc))
	if err != nil {
		t.Fatal(err)
	}

	if err := upload(c); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	time.Sleep(closeObserve)
	if p.Open() != 1 {
		t.Fatalf("open = %d after close, want the supplied connection still open", p.Open())
	}
	accepted := p.Accepted()

	resp, err := hc.Get(p.URL())
	if err != nil {
		t.Fatalf("supplied client after close: %v", err)
	}
	_ = resp.Body.Close()
	if p.Accepted() != accepted {
		t.Fatalf("supplied client opened a new connection: accepted %d, was %d", p.Accepted(), accepted)
	}
	if hc.Transport != http.RoundTripper(tr) {
		t.Fatal("supplied client's transport was replaced")
	}
}

func TestCLOSE3_CloseFailsAHeldUpload(t *testing.T) {
	p := startProbe(t, heldRequest)
	c := probeClient(t, p)

	// Two uploads: the second may still be queued when Close runs.
	errs := make(chan error, 2)
	for range 2 {
		go func() { errs <- upload(c) }()
	}
	eventually(t, "probe holds a request", closeDeadline, func() bool { return p.Accepted() > 0 })
	time.Sleep(closeObserve / 5)

	start := time.Now()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case err := <-errs:
			if !errors.Is(err, ErrClosed) {
				t.Fatalf("err = %v, want ErrClosed", err)
			}
		case <-time.After(closeDeadline):
			t.Fatal("upload still running after close")
		}
	}
	if took := time.Since(start); took > closeDeadline {
		t.Fatalf("uploads failed after %v, want <= %v", took, closeDeadline)
	}
	eventually(t, "probe sees the connection end", closeDeadline, func() bool { return p.Open() == 0 })
}

func TestCLOSE4_RepeatedAndConcurrentCloseIsHarmless(t *testing.T) {
	p := startProbe(t, 0)
	c := probeClient(t, p)
	if err := upload(c); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		if err := c.Close(); err != nil {
			t.Fatalf("repeated close: %v", err)
		}
	}

	fresh := probeClient(t, p)
	if err := upload(fresh); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, closeCalls)
	for range closeCalls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- fresh.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent close: %v", err)
		}
	}

	eventually(t, "every connection ended", closeDeadline, func() bool { return p.Open() == 0 })
	if p.Accepted() != 2 {
		t.Fatalf("accepted = %d, want 2 (one per client)", p.Accepted())
	}
}

func TestCLOSE5_UploadAfterCloseFailsAndOpensNoConnection(t *testing.T) {
	p := startProbe(t, 0)
	c := probeClient(t, p)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	err := upload(c)
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	var ie *IngestError
	if !errors.As(err, &ie) {
		t.Fatalf("err = %T, want an *IngestError carrying ErrClosed", err)
	}

	time.Sleep(closeObserve)
	if p.Accepted() != 0 {
		t.Fatalf("accepted = %d after a closed upload, want 0", p.Accepted())
	}
}

type countingProvider struct {
	auth.TokenProvider
	closes atomic.Int32
}

func (p *countingProvider) Close() error {
	p.closes.Add(1)

	return nil
}

func TestCLOSE6_SuppliedTokenProviderIsNotClosed(t *testing.T) {
	p := startProbe(t, 0)
	provider := &countingProvider{TokenProvider: auth.NoOp}
	c, err := NewDirectIngestClient(p.URL(), WithTrustAll(true), WithTokenProvider(provider))
	if err != nil {
		t.Fatal(err)
	}
	h2c(c.http.Transport.(*http.Transport))

	if err := upload(c); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	if n := provider.closes.Load(); n != 0 {
		t.Fatalf("provider closed %d times, want 0", n)
	}
}

// CLOSE-7: named skip, see close.support.go.droppedClient in conformance/manifest.json.
func TestCLOSE7_DroppedClientIsANamedSkip(t *testing.T) {
	t.Skip("na: finalizers are discouraged and give no reliable hook; the behaviour is documented")
}
