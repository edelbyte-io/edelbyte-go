package queryclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"go.edelbyte.io/sdk/internal/transport/transporttest"
)

const (
	testPing    = time.Second
	holdFor     = 5 * time.Second
	closeWithin = 5 * time.Second
	closeSeen   = time.Second
	pollEvery   = 10 * time.Millisecond
	minPings    = 3
	callBudget  = 30 * time.Second
	query       = "print 1"
)

// h2cClient builds a default client with short ping settings and prior-knowledge h2c.
func h2cClient(t *testing.T, url string) *V2QueryClient {
	t.Helper()

	c, err := New(url, WithTrustAll(true), WithRetryPolicy(NoRetry()))
	if err != nil {
		t.Fatal(err)
	}

	tr := c.http.Transport.(*http.Transport)
	tr.HTTP2.SendPingTimeout = testPing
	tr.HTTP2.PingTimeout = testPing
	tr.Protocols = new(http.Protocols)
	tr.Protocols.SetUnencryptedHTTP2(true)

	return c
}

func TestKEEPALIVE1_PingSentWhileResponseHeld(t *testing.T) {
	p, err := transporttest.Start(transporttest.Options{HoldResponse: holdFor})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), callBudget)
	defer cancel()
	_, _ = h2cClient(t, p.URL()).ExecuteQuery(ctx, "db", query, nil)

	if n := len(p.Pings()); n < minPings {
		t.Fatalf("pings = %d, want >= %d", n, minPings)
	}
}

func TestKEEPALIVE2_WithheldAckClosesConnection(t *testing.T) {
	p, err := transporttest.Start(transporttest.Options{HoldResponse: callBudget, PingAck: transporttest.Withhold})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), callBudget)
	defer cancel()

	start := time.Now()
	_, err = h2cClient(t, p.URL()).ExecuteQuery(ctx, "db", query, nil)

	if err == nil {
		t.Fatal("call succeeded, want transport error")
	}
	if ctx.Err() != nil {
		t.Fatalf("call hung until the context expired: %v", err)
	}
	if took := time.Since(start); took > closeWithin {
		t.Fatalf("failed after %v, want <= %v", took, closeWithin)
	}
	// The probe reads the close a moment after the call returns.
	deadline := time.Now().Add(closeSeen)
	for p.ClosedAt().IsZero() && time.Now().Before(deadline) {
		time.Sleep(pollEvery)
	}
	if p.ClosedAt().IsZero() {
		t.Fatal("probe did not see the connection close")
	}
}

// protoRecorder is a TLS h2 server that records the ALPN list each client offers.
func protoRecorder(t *testing.T) (*httptest.Server, func() []string) {
	t.Helper()

	var mu sync.Mutex
	var offered []string

	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	s.EnableHTTP2 = true
	s.TLS = &tls.Config{GetConfigForClient: func(h *tls.ClientHelloInfo) (*tls.Config, error) {
		mu.Lock()
		offered = h.SupportedProtos
		mu.Unlock()

		return nil, nil
	}}
	s.StartTLS()
	t.Cleanup(s.Close)

	return s, func() []string {
		mu.Lock()
		defer mu.Unlock()

		return offered
	}
}

func TestKEEPALIVE4_QueryOffersH2ThenHTTP11(t *testing.T) {
	s, offered := protoRecorder(t)

	c, err := New(s.URL, WithTrustAll(true), WithRetryPolicy(NoRetry()))
	if err != nil {
		t.Fatal(err)
	}
	tr := c.http.Transport.(*http.Transport)
	tr.TLSClientConfig = &tls.Config{RootCAs: x509.NewCertPool()}
	tr.TLSClientConfig.RootCAs.AddCert(s.Certificate())

	_, _ = c.ExecuteQuery(context.Background(), "db", query, nil)

	got := offered()
	if len(got) != 2 || got[0] != "h2" || got[1] != "http/1.1" {
		t.Fatalf("ALPN offered = %v, want [h2 http/1.1]", got)
	}
}

// A supplied client keeps its own behaviour on the wire: held against the PING probe it sends no PING.
// The hold (5 s) is shorter than the SDK's 10 s default, so this pins only a shorter injected interval;
// TestKEEPALIVE6_SuppliedClientUntouched pins that the supplied transport is not replaced or modified.
func TestKEEPALIVE6_SuppliedClientSendsNoPings(t *testing.T) {
	p, err := transporttest.Start(transporttest.Options{HoldResponse: holdFor})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	tr := &http.Transport{Protocols: new(http.Protocols)}
	tr.Protocols.SetUnencryptedHTTP2(true)
	c, err := New(p.URL(), WithTrustAll(true), WithRetryPolicy(NoRetry()), WithHTTPClient(&http.Client{Transport: tr}))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), callBudget)
	defer cancel()
	_, _ = c.ExecuteQuery(ctx, "db", query, nil)

	if n := len(p.Pings()); n != 0 {
		t.Fatalf("pings = %d, want 0 on a supplied client", n)
	}
	// Go fills in an empty HTTP2 config on first use; the SDK must not have set a ping.
	if tr.HTTP2 != nil && (tr.HTTP2.SendPingTimeout != 0 || tr.HTTP2.PingTimeout != 0) {
		t.Fatalf("supplied transport was given ping settings: %+v", tr.HTTP2)
	}
}

func TestKEEPALIVE6_SuppliedClientUntouched(t *testing.T) {
	tr := &http.Transport{}
	hc := &http.Client{Transport: tr}

	c, err := New("http://127.0.0.1:1", WithTrustAll(true), WithHTTPClient(hc))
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

	c, err := New(d.URL(), WithTrustAll(true), WithRetryPolicy(NoRetry()))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), callBudget)
	defer cancel()

	if _, err := c.ExecuteQuery(ctx, "db", query, nil); err == nil {
		t.Fatal("call succeeded, want transport error")
	}
	if n := d.Requests(); n != 1 {
		t.Fatalf("requests received = %d, want 1", n)
	}
}

// The replay risk is a reused pooled connection the server closed after the request was sent.
func TestKEEPALIVE11_NotReplayedOnReusedConnection(t *testing.T) {
	for name, call := range map[string]func(*V2QueryClient, context.Context) error{
		"query": func(c *V2QueryClient, ctx context.Context) error {
			_, err := c.ExecuteQuery(ctx, "db", query, nil)
			return err
		},
		"mgmt": func(c *V2QueryClient, ctx context.Context) error {
			_, err := c.ExecuteMgmt(ctx, "db", ".show tables", nil)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			d, err := transporttest.StartDropperAfterFirst()
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()

			c, err := New(d.URL(), WithTrustAll(true), WithRetryPolicy(NoRetry()))
			if err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), callBudget)
			defer cancel()

			_ = call(c, ctx) // warms the pool: the server answers and keeps the connection
			if err := call(c, ctx); err == nil {
				t.Fatal("second call succeeded, want transport error")
			}
			if n := d.Requests(); n != 2 {
				t.Fatalf("requests received = %d, want 2 (no replay)", n)
			}
			if n := d.Conns(); n != 1 {
				t.Fatalf("connections accepted = %d, want 1 (the second call must reuse the pooled connection)", n)
			}
		})
	}
}

func TestRedirectsNotFollowed(t *testing.T) {
	var hits int
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits++ }))
	defer target.Close()
	origin := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusFound))
	defer origin.Close()

	c, err := New(origin.URL, WithTrustAll(true))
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
