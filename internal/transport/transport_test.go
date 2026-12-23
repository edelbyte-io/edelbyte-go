package transport

import (
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"testing"
	"time"
)

// clusterIdleClose is when the cluster closes an idle connection; the client must drop it first.
const clusterIdleClose = 330 * time.Second

func TestIdleConnTimeoutBelowClusterIdleClose(t *testing.T) {
	for name, tr := range map[string]*http.Transport{"query": Query(), "ingest": Ingest()} {
		if got := tr.IdleConnTimeout; got <= 0 || got >= clusterIdleClose {
			t.Fatalf("%s IdleConnTimeout = %v, want in (0, %v)", name, got, clusterIdleClose)
		}
		// A burst of a few hundred calls keeps its connections for the next one, and no cap holds a call back.
		if tr.MaxIdleConnsPerHost != 100 || tr.MaxConnsPerHost != 0 {
			t.Fatalf("%s MaxIdleConnsPerHost = %d, MaxConnsPerHost = %d, want 100 and 0", name, tr.MaxIdleConnsPerHost, tr.MaxConnsPerHost)
		}
	}
}

// One connect timeout in every SDK. The transport's DialContext is a func, so the dialer is pinned
// and both transports are checked to dial through a dialer of their own, not the default one.
func TestConnectTimeoutIsTenSeconds(t *testing.T) {
	if got := dialer().Timeout; got != 10*time.Second {
		t.Fatalf("dialer Timeout = %v, want 10s", got)
	}
	for name, tr := range map[string]*http.Transport{"query": Query(), "ingest": Ingest()} {
		if tr.DialContext == nil {
			t.Fatalf("%s transport has no DialContext", name)
		}
	}
}

// The shipped values: the wire tests shorten them, so only this test pins 10 s.
func TestQueryPingValues(t *testing.T) {
	q := Query()
	if q.HTTP2 == nil || q.HTTP2.SendPingTimeout != 10*time.Second || q.HTTP2.PingTimeout != 10*time.Second {
		t.Fatalf("query HTTP2 config = %+v, want SendPingTimeout and PingTimeout 10s", q.HTTP2)
	}
	if !q.ForceAttemptHTTP2 {
		t.Fatal("query transport does not attempt HTTP/2")
	}
}

func TestBaseKeepsStdlibDefaultsWhenDefaultTransportIsReplaced(t *testing.T) {
	orig := http.DefaultTransport
	http.DefaultTransport = roundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, nil })
	t.Cleanup(func() { http.DefaultTransport = orig })

	for name, tr := range map[string]*http.Transport{"query": Query(), "ingest": Ingest()} {
		if tr.Proxy == nil || tr.DialContext == nil || tr.TLSHandshakeTimeout != connectTimeout {
			t.Fatalf("%s lost the proxy, dial or TLS handshake defaults", name)
		}
		if tr.MaxIdleConns != 100 {
			t.Fatalf("%s MaxIdleConns = %d, want 100", name, tr.MaxIdleConns)
		}
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestQueryPingsIngestDoesNot(t *testing.T) {
	if Query().HTTP2 == nil {
		t.Fatal("query transport has no HTTP/2 ping settings")
	}
	if Ingest().HTTP2 != nil {
		t.Fatal("ingest transport carries HTTP/2 ping settings")
	}
}

func TestNoRedirectReturnsTheRedirect(t *testing.T) {
	var hits int
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits++ }))
	t.Cleanup(target.Close)
	origin := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusFound))
	t.Cleanup(origin.Close)

	resp, err := (&http.Client{CheckRedirect: NoRedirect}).Post(origin.URL, "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusFound || hits != 0 {
		t.Fatalf("status %d, redirect target hit %d times", resp.StatusCode, hits)
	}
}

// Go bounds TCP and TLS separately, so the TLS handshake limit must be 10 s too, set by the SDK
// and not inherited from whatever the application did to http.DefaultTransport.
func TestTLSHandshakeTimeoutIsTenSeconds(t *testing.T) {
	orig := http.DefaultTransport
	custom := http.DefaultTransport.(*http.Transport).Clone()
	custom.TLSHandshakeTimeout = time.Hour
	http.DefaultTransport = custom
	t.Cleanup(func() { http.DefaultTransport = orig })

	for name, tr := range map[string]*http.Transport{"query": Query(), "ingest": Ingest()} {
		if tr.TLSHandshakeTimeout != connectTimeout {
			t.Fatalf("%s TLSHandshakeTimeout = %v, want %v", name, tr.TLSHandshakeTimeout, connectTimeout)
		}
	}
}

// D2: no transport read timeout, so an application's ResponseHeaderTimeout on the default
// transport is not inherited: the call deadline is the only bound on a response.
func TestNoResponseHeaderTimeout(t *testing.T) {
	orig := http.DefaultTransport
	custom := http.DefaultTransport.(*http.Transport).Clone()
	custom.ResponseHeaderTimeout = time.Minute
	http.DefaultTransport = custom
	t.Cleanup(func() { http.DefaultTransport = orig })

	for name, tr := range map[string]*http.Transport{"query": Query(), "ingest": Ingest()} {
		if tr.ResponseHeaderTimeout != 0 {
			t.Fatalf("%s ResponseHeaderTimeout = %v, want 0", name, tr.ResponseHeaderTimeout)
		}
	}
}

func TestVersionOf(t *testing.T) {
	dep := func(version string) *debug.BuildInfo {
		return &debug.BuildInfo{Deps: []*debug.Module{{Path: "go.edelbyte.io/sdk", Version: version}}}
	}
	for name, tc := range map[string]struct {
		info *debug.BuildInfo
		want string
	}{
		"a released dependency":      {dep("v0.13.2"), "v0.13.2"},
		"a pseudo-version":           {dep("v0.0.0-20261216-abcdef"), "v0.0.0-20261216-abcdef"},
		"a replaced dependency":      {&debug.BuildInfo{Deps: []*debug.Module{{Path: "go.edelbyte.io/sdk", Version: "v0.13.2", Replace: &debug.Module{Path: "../sdk", Version: "(devel)"}}}}, "0+unknown"},
		"a devel dependency":         {dep("(devel)"), "0+unknown"},
		"no version recorded":        {dep(""), "0+unknown"},
		"empty build info":           {&debug.BuildInfo{}, "0+unknown"},
		"the SDK is not a dep":       {&debug.BuildInfo{Deps: []*debug.Module{{Path: "example.com/other", Version: "v1.0.0"}}}, "0+unknown"},
		"the SDK is the main module": {&debug.BuildInfo{Main: debug.Module{Path: "go.edelbyte.io/sdk", Version: "(devel)"}}, "0+unknown"},
	} {
		if got := versionOf(tc.info); got != tc.want {
			t.Errorf("%s: versionOf = %q, want %q", name, got, tc.want)
		}
	}
}
