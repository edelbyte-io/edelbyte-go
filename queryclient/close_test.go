package queryclient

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
)

var _ io.Closer = (*V2QueryClient)(nil)

func startProbe(t *testing.T, hold time.Duration) *transporttest.Probe {
	t.Helper()

	p, err := transporttest.Start(transporttest.Options{HoldResponse: hold})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)

	return p
}

// touch opens a connection. The probe's empty body fails decoding, so the error is ignored.
func touch(t *testing.T, c *V2QueryClient, p *transporttest.Probe) {
	t.Helper()

	_, _ = c.ExecuteQuery(context.Background(), "db", query, nil)
	if p.Accepted() == 0 {
		t.Fatal("request never reached the probe")
	}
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

// suppliedClient is the caller's own client, h2c to the probe.
func suppliedClient() (*http.Client, *http.Transport) {
	tr := transport.Query()
	tr.Protocols = new(http.Protocols)
	tr.Protocols.SetUnencryptedHTTP2(true)

	return &http.Client{Transport: tr}, tr
}

func TestCLOSE1_CloseEndsTheIdleConnection(t *testing.T) {
	p := startProbe(t, 0)
	c := h2cClient(t, p.URL())

	touch(t, c, p)
	if p.Open() != 1 {
		t.Fatalf("open = %d after one request, want 1", p.Open())
	}

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	eventually(t, "probe sees the connection end", closeDeadline, func() bool { return p.Open() == 0 })
	// The probe reads frames in order, so a PING the client wrote before closing is counted by now:
	// the baseline is taken here, not before Close.
	pings, accepted := len(p.Pings()), p.Accepted()
	time.Sleep(closeObserve)
	if got := len(p.Pings()); got != pings {
		t.Fatalf("pings after close = %d, want %d", got, pings)
	}
	if got := p.Accepted(); got != accepted {
		t.Fatalf("accepted = %d after close, want %d: a closed client opened a connection", got, accepted)
	}
}

func TestCLOSE2_SuppliedClientIsLeftUntouched(t *testing.T) {
	p := startProbe(t, 0)
	hc, tr := suppliedClient()
	c, err := New(p.URL(), WithTrustAll(true), WithHTTPClient(hc))
	if err != nil {
		t.Fatal(err)
	}

	touch(t, c, p)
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

func TestCLOSE3_CloseFailsAHeldRequest(t *testing.T) {
	calls := map[string]func(*V2QueryClient) error{
		"query": func(c *V2QueryClient) error {
			_, err := c.ExecuteQuery(context.Background(), "db", query, nil)
			return err
		},
		"mgmt": func(c *V2QueryClient) error {
			_, err := c.ExecuteMgmt(context.Background(), "db", ".show tables", nil)
			return err
		},
		"streaming": func(c *V2QueryClient) error {
			r, err := c.ExecuteQueryStreaming(context.Background(), "db", query, nil)
			if err != nil {
				return err
			}
			defer func() { _ = r.Close() }()
			_, _, err = r.NextTable()

			return err
		},
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			p := startProbe(t, heldRequest)
			c := h2cClient(t, p.URL())

			// Two calls: the second may still be queued when Close runs.
			errs := make(chan error, 2)
			for range 2 {
				go func() { errs <- call(c) }()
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
					t.Fatal("call still running after close")
				}
			}
			if took := time.Since(start); took > closeDeadline {
				t.Fatalf("calls failed after %v, want <= %v", took, closeDeadline)
			}
			eventually(t, "probe sees the connection end", closeDeadline, func() bool { return p.Open() == 0 })
		})
	}
}

func TestCLOSE4_RepeatedAndConcurrentCloseIsHarmless(t *testing.T) {
	p := startProbe(t, 0)
	c := h2cClient(t, p.URL())
	touch(t, c, p)

	for range 2 {
		if err := c.Close(); err != nil {
			t.Fatalf("repeated close: %v", err)
		}
	}

	fresh := h2cClient(t, p.URL())
	touch(t, fresh, p)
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

func TestCLOSE5_RequestAfterCloseFailsAndOpensNoConnection(t *testing.T) {
	p := startProbe(t, 0)
	c := h2cClient(t, p.URL())
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	accepted := p.Accepted()

	calls := map[string]func() error{
		"query": func() error { _, err := c.ExecuteQuery(context.Background(), "db", query, nil); return err },
		"mgmt":  func() error { _, err := c.ExecuteMgmt(context.Background(), "db", ".show tables", nil); return err },
		"readonly": func() error {
			_, err := c.ExecuteReadOnly(context.Background(), "db", query, nil)
			return err
		},
		"streaming": func() error {
			_, err := c.ExecuteQueryStreaming(context.Background(), "db", query, nil)
			return err
		},
	}
	for name, call := range calls {
		err := call()
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("%s: err = %v, want ErrClosed", name, err)
		}
		var qe *QueryError
		if !errors.As(err, &qe) {
			t.Fatalf("%s: err = %T, want a *QueryError carrying ErrClosed", name, err)
		}
	}

	time.Sleep(closeObserve)
	if p.Accepted() != accepted {
		t.Fatalf("accepted = %d after closed calls, want %d", p.Accepted(), accepted)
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
	c, err := New(p.URL(), WithTrustAll(true), WithTokenProvider(provider))
	if err != nil {
		t.Fatal(err)
	}
	tr := c.http.Transport.(*http.Transport)
	tr.Protocols = new(http.Protocols)
	tr.Protocols.SetUnencryptedHTTP2(true)

	touch(t, c, p)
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
