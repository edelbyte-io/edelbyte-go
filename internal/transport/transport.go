// Package transport builds the SDK's default HTTP transports, shared by the query and ingest
// clients.
package transport

import (
	"net"
	"net/http"
	"time"
)

const (
	// pingInterval: Go pings after this much read-idle time, so no hop sees more idle.
	pingInterval = 10 * time.Second
	// pingTimeout: an unanswered PING closes the connection, so ~20 s in total.
	pingTimeout = 10 * time.Second
	// idleConnTimeout stays below the cluster's own idle close, so a pooled connection is
	// never reused just as the cluster closes it.
	idleConnTimeout = 300 * time.Second
	// connectTimeout: an unreachable host or a stalled TLS handshake fails in 10 s, the same in every SDK,
	// not when the OS gives up. Go has separate TCP and TLS limits, so both get this value.
	connectTimeout = 10 * time.Second
	// tcpKeepAlive is the standard library's default probe interval, kept.
	tcpKeepAlive = 30 * time.Second
	// maxIdleConnsPerHost keeps the connections of one burst of a few hundred calls for the next, instead of the
	// standard library's 2 and a new handshake each.
	maxIdleConnsPerHost = 100
)

// Query returns HTTP/2 (ALPN, HTTP/1.1 fallback) with PING keep-alive.
func Query() *http.Transport {
	t := base()
	t.ForceAttemptHTTP2 = true
	t.HTTP2 = &http.HTTP2Config{SendPingTimeout: pingInterval, PingTimeout: pingTimeout}

	return t
}

// Ingest returns an HTTP/1.1-only transport: no HTTP/2, no PING.
func Ingest() *http.Transport {
	t := base()
	t.ForceAttemptHTTP2 = false
	t.HTTP2 = nil
	t.Protocols = new(http.Protocols)
	t.Protocols.SetHTTP1(true)

	return t
}

// NoRedirect returns a 3xx as is: following it could carry the bearer token to another host.
func NoRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// dialer is the SDK's TCP dialer: the connect timeout is 10 s (the standard library's is 30 s).
func dialer() *net.Dialer {
	return &net.Dialer{Timeout: connectTimeout, KeepAlive: tcpKeepAlive}
}

// base clones http.DefaultTransport. If the application replaced it with something that is
// not an *http.Transport, the standard library's own defaults are rebuilt instead, so the
// proxy environment is kept. The dial and TLS handshake timeouts are the SDK's own, and there
// is no transport read timeout: the call deadline bounds a response.
func base() *http.Transport {
	var t *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		t = dt.Clone()
	} else {
		t = &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          100,
			ExpectContinueTimeout: 1 * time.Second,
		}
	}
	t.IdleConnTimeout = idleConnTimeout
	t.MaxIdleConnsPerHost = maxIdleConnsPerHost
	t.DialContext = dialer().DialContext
	t.TLSHandshakeTimeout = connectTimeout
	t.ResponseHeaderTimeout = 0

	return t
}
