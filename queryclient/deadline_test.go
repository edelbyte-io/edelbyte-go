package queryclient

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/wire"
)

const (
	shortDeadline = 50 * time.Millisecond
	// backstop ends a call that the SDK deadline should have ended: a regression then fails fast
	// with the caller's own deadline error, not the SDK's, and the assertions catch it.
	backstop = 5 * time.Second
	// holdTime is how long a silent server holds a request, well past backstop.
	holdTime = 10 * time.Second
)

func backstopCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), backstop)
	t.Cleanup(cancel)
	return ctx
}

// silentServer holds every request until release is closed, then answers body. arrived gets one
// signal per request that reached the handler.
func silentServer(t *testing.T, hold time.Duration, body string) (*httptest.Server, <-chan struct{}) {
	t.Helper()
	release := make(chan struct{})
	arrived := make(chan struct{}, 16)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrived <- struct{}{}
		select {
		case <-time.After(hold):
		case <-release:
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) }) // runs first: frees held handlers so Close returns
	return srv, arrived
}

func newClient(t *testing.T, url string, opts ...ClientOption) *V2QueryClient {
	t.Helper()
	c, err := New(url, append([]ClientOption{WithTrustAll(true), WithRetryPolicy(NoRetry())}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestQueryDeadlineFiresAsQueryError(t *testing.T) {
	srv, _ := silentServer(t, holdTime, "[]")
	c := newClient(t, srv.URL, WithQueryTimeout(shortDeadline))

	_, err := c.ExecuteQuery(backstopCtx(t), "db", "T", &ClientRequestProperties{ClientRequestID: "rid-q"})

	var qe *QueryError
	if !errors.As(err, &qe) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want *QueryError with DeadlineExceeded cause", err)
	}
	if !strings.HasPrefix(qe.Message, "executeQuery: ") || !strings.Contains(qe.Message, "deadline exceeded after 50ms") {
		t.Fatalf("message %q, want the executeQuery prefix and \"deadline exceeded after 50ms\"", qe.Message)
	}
	if qe.RequestID != "rid-q" {
		t.Fatalf("RequestID = %q, want rid-q", qe.RequestID)
	}
}

func TestManagementDeadlineIsSeparateFromQuery(t *testing.T) {
	srv, _ := silentServer(t, holdTime, `{"Tables":[]}`)
	c := newClient(t, srv.URL, WithQueryTimeout(time.Hour), WithManagementTimeout(shortDeadline))

	_, err := c.ExecuteMgmt(backstopCtx(t), "db", ".show tables", &ClientRequestProperties{ClientRequestID: "rid-m"})

	var qe *QueryError
	if !errors.As(err, &qe) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want *QueryError with DeadlineExceeded cause", err)
	}
	if qe.RequestID != "rid-m" {
		t.Fatalf("RequestID = %q, want rid-m", qe.RequestID)
	}
	if !strings.HasPrefix(qe.Message, "executeMgmt: ") || !strings.Contains(qe.Message, "after 50ms") {
		t.Fatalf("message %q, want the executeMgmt prefix and \"after 50ms\"", qe.Message)
	}
}

// A server silent past the deadline-off setting still completes: no read timeout in the transport.
func TestDeadlineOffLetsSilentQueryFinish(t *testing.T) {
	srv, _ := silentServer(t, 3*shortDeadline, "[]")
	c := newClient(t, srv.URL, WithQueryTimeout(0))

	if _, err := c.ExecuteQuery(backstopCtx(t), "db", "T", nil); err != nil {
		t.Fatalf("err = %v, want success", err)
	}
}

func TestDeadlineOffLetsSilentManagementFinish(t *testing.T) {
	srv, _ := silentServer(t, 3*shortDeadline, `{"Tables":[]}`)
	c := newClient(t, srv.URL, WithManagementTimeout(0))

	if _, err := c.ExecuteMgmt(backstopCtx(t), "db", ".show tables", nil); err != nil {
		t.Fatalf("err = %v, want success", err)
	}
}

// The behavioural off tests also pass under a long default, so the option values are pinned too.
func TestTimeoutOptionValues(t *testing.T) {
	off := newClient(t, "http://127.0.0.1:1", WithQueryTimeout(0), WithManagementTimeout(0))
	if off.queryTimeout != 0 || off.managementTimeout != 0 {
		t.Fatalf("deadlines = %v / %v, want zero (off)", off.queryTimeout, off.managementTimeout)
	}

	neg := newClient(t, "http://127.0.0.1:1", WithQueryTimeout(-time.Second), WithManagementTimeout(-time.Second))
	if neg.queryTimeout != defaultQueryTimeout || neg.managementTimeout != defaultManagementTimeout {
		t.Fatalf("deadlines = %v / %v, want the defaults kept on a negative value", neg.queryTimeout, neg.managementTimeout)
	}
}

func TestDefaultDeadlinesAreSet(t *testing.T) {
	c := newClient(t, "http://127.0.0.1:1")
	if c.queryTimeout != 270*time.Second || c.managementTimeout != 630*time.Second {
		t.Fatalf("deadlines = %v / %v, want 270s / 630s", c.queryTimeout, c.managementTimeout)
	}
}

// A supplied client is used as is: the SDK adds no deadline, even when one is asked for.
func TestSuppliedClientGetsNoDeadline(t *testing.T) {
	c := newClient(t, "http://127.0.0.1:1", WithHTTPClient(&http.Client{}), WithQueryTimeout(shortDeadline))
	if c.queryTimeout != 0 || c.managementTimeout != 0 {
		t.Fatalf("deadlines = %v / %v, want none", c.queryTimeout, c.managementTimeout)
	}
}

// Streaming has no deadline: a stream that outlasts the query timeout still completes.
func TestStreamingHasNoDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"FrameType":"DataSetHeader","IsProgressive":false,"Version":"v2.0"},`))
		w.(http.Flusher).Flush()
		time.Sleep(3 * shortDeadline)
		_, _ = w.Write([]byte(`{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}]`))
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL, WithQueryTimeout(shortDeadline))

	res, err := c.ExecuteQueryStreaming(backstopCtx(t), "db", "T", nil)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	defer func() { _ = res.Close() }()

	if _, ok, err := res.NextTable(); err != nil || ok {
		t.Fatalf("NextTable = (%v, %v), want (false, nil)", ok, err)
	}
}

func TestCallerCancelStaysCancel(t *testing.T) {
	srv, arrived := silentServer(t, holdTime, "[]")
	c := newClient(t, srv.URL)
	ctx, cancel := context.WithCancel(backstopCtx(t))
	go func() {
		<-arrived
		cancel()
	}()

	_, err := c.ExecuteQuery(ctx, "db", "T", nil)

	var qe *QueryError
	if !errors.Is(err, context.Canceled) || errors.As(err, &qe) {
		t.Fatalf("err = %v, want plain context.Canceled, not a QueryError", err)
	}
}

func TestStreamingCallerCancelStaysCancel(t *testing.T) {
	srv, arrived := silentServer(t, holdTime, "[]")
	c := newClient(t, srv.URL)
	ctx, cancel := context.WithCancel(backstopCtx(t))
	go func() {
		<-arrived
		cancel()
	}()

	_, err := c.ExecuteQueryStreaming(ctx, "db", "T", nil)

	var qe *QueryError
	if !errors.Is(err, context.Canceled) || errors.As(err, &qe) {
		t.Fatalf("err = %v, want plain context.Canceled, not a QueryError", err)
	}
}

func TestStreamingCallerDeadlineStaysTheirs(t *testing.T) {
	srv, _ := silentServer(t, holdTime, "[]")
	c := newClient(t, srv.URL)
	ctx, cancel := context.WithTimeout(context.Background(), shortDeadline)
	defer cancel()

	_, err := c.ExecuteQueryStreaming(ctx, "db", "T", nil)

	var qe *QueryError
	if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &qe) {
		t.Fatalf("err = %v, want the caller's own DeadlineExceeded, not a QueryError", err)
	}
}

func TestCallerDeadlineStaysTheirs(t *testing.T) {
	srv, _ := silentServer(t, holdTime, "[]")
	c := newClient(t, srv.URL)
	ctx, cancel := context.WithTimeout(context.Background(), shortDeadline)
	defer cancel()

	_, err := c.ExecuteQuery(ctx, "db", "T", nil)

	var qe *QueryError
	if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &qe) {
		t.Fatalf("err = %v, want the caller's own DeadlineExceeded, not a QueryError", err)
	}
}

func TestConnectRefusedIsQueryError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	c := newClient(t, "http://"+addr)
	const rid = "rid-refused"

	for name, call := range map[string]func() error{
		"executeQuery": func() error {
			_, err := c.ExecuteQuery(context.Background(), "db", "T", &ClientRequestProperties{ClientRequestID: rid})
			return err
		},
		"executeMgmt": func() error {
			_, err := c.ExecuteMgmt(context.Background(), "db", ".show tables", &ClientRequestProperties{ClientRequestID: rid})
			return err
		},
		"executeQueryStreaming": func() error {
			_, err := c.ExecuteQueryStreaming(context.Background(), "db", "T", &ClientRequestProperties{ClientRequestID: rid})
			return err
		},
	} {
		err := call()
		var qe *QueryError
		var ne net.Error
		var oe *net.OpError
		if !errors.As(err, &qe) || !errors.As(err, &oe) || !errors.As(err, &ne) {
			t.Fatalf("%s: err = %v, want *QueryError with the net error as cause", name, err)
		}
		if qe.RequestID != rid {
			t.Fatalf("%s: RequestID = %q, want %q", name, qe.RequestID, rid)
		}
		if !strings.HasPrefix(qe.Message, name+": ") {
			t.Fatalf("%s: message %q lacks the op prefix", name, qe.Message)
		}
		if strings.Contains(qe.Message, oe.Error()) {
			t.Fatalf("%s: message %q repeats the cause", name, qe.Message)
		}
		if !strings.Contains(err.Error(), oe.Error()) {
			t.Fatalf("%s: Error() %q lacks the cause %q", name, err.Error(), oe.Error())
		}
	}
}

func TestTruncatedBodyIsQueryError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = w.Write([]byte("["))
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)

	for name, call := range map[string]func() error{
		"query": func() error { _, err := c.ExecuteQuery(context.Background(), "db", "T", nil); return err },
		"mgmt":  func() error { _, err := c.ExecuteMgmt(context.Background(), "db", ".show tables", nil); return err },
	} {
		err := call()
		var qe *QueryError
		var te *wire.TransportError
		if !errors.As(err, &qe) || !errors.As(err, &te) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("%s: err = %v, want *QueryError caused by a TransportError wrapping io.ErrUnexpectedEOF", name, err)
		}
	}
}

// A non-2xx response whose body breaks keeps its status and the read error.
func TestErrorBodyResetKeepsStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)
	const rid = "rid-body"

	for name, call := range map[string]func() error{
		"executeQuery": func() error {
			_, err := c.ExecuteQuery(backstopCtx(t), "db", "T", &ClientRequestProperties{ClientRequestID: rid})
			return err
		},
		"executeMgmt": func() error {
			_, err := c.ExecuteMgmt(backstopCtx(t), "db", ".show tables", &ClientRequestProperties{ClientRequestID: rid})
			return err
		},
	} {
		err := call()
		var qe *QueryError
		if !errors.As(err, &qe) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("%s: err = %v, want *QueryError with io.ErrUnexpectedEOF cause", name, err)
		}
		if qe.StatusCode != http.StatusInternalServerError || qe.RequestID != rid {
			t.Fatalf("%s: status = %d, id = %q, want 500 and %q", name, qe.StatusCode, qe.RequestID, rid)
		}
		if !strings.HasPrefix(qe.Message, name+": HTTP 500") {
			t.Fatalf("%s: message %q lacks the op and status", name, qe.Message)
		}
	}
}

func TestMalformedJSONBodyIsQueryError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("not json"))
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)

	for name, call := range map[string]func() error{
		"query": func() error { _, err := c.ExecuteQuery(context.Background(), "db", "T", nil); return err },
		"mgmt":  func() error { _, err := c.ExecuteMgmt(context.Background(), "db", ".show tables", nil); return err },
	} {
		err := call()
		var qe *QueryError
		var te *wire.TransportError
		var se *json.SyntaxError
		if !errors.As(err, &qe) || !errors.As(err, &te) || !errors.As(err, &se) {
			t.Fatalf("%s: err = %v, want *QueryError caused by a TransportError wrapping *json.SyntaxError", name, err)
		}
	}
}

// A reset after a few bytes of the stream keeps the net error reachable through the QueryError.
func TestStreamResetKeepsCause(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		_, _ = w.Write([]byte(`[{"FrameType":"DataSetHeader","IsProgressive":false,"Version":"v2.0"},`))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)

	res, err := c.ExecuteQueryStreaming(backstopCtx(t), "db", "T", nil)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	defer func() { _ = res.Close() }()

	_, _, err = res.NextTable()

	var qe *QueryError
	if !errors.As(err, &qe) || qe.Cause == nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want *QueryError with the read error as Cause", err)
	}
	if n := strings.Count(err.Error(), qe.Cause.Error()); n != 1 {
		t.Fatalf("Error() %q prints the cause %d times, want once", err.Error(), n)
	}
}

// A malformed frame mid-stream keeps the parse error as Cause.
func TestStreamParseErrorKeepsCause(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"FrameType":"DataSetHeader","IsProgressive":false,"Version":"v2.0"}, @@@`))
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)

	res, err := c.ExecuteQueryStreaming(backstopCtx(t), "db", "T", nil)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	defer func() { _ = res.Close() }()

	_, _, err = res.NextTable()

	var qe *QueryError
	var spe *StreamParseError
	if !errors.As(err, &qe) || qe.Cause == nil || !errors.As(err, &spe) {
		t.Fatalf("err = %v, want *QueryError with a *StreamParseError Cause", err)
	}
}

// failingProvider makes the auth step of a call fail, which is not a transport failure.
type failingProvider struct{ err error }

func (p failingProvider) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	return auth.AccessToken{}, p.err
}

func (p failingProvider) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }

func (p failingProvider) Close() error { return nil }

func TestAuthErrorIsNotRetyped(t *testing.T) {
	boom := errors.New("boom")
	c := newClient(t, "http://127.0.0.1:1", WithTokenProvider(failingProvider{err: boom}))

	_, err := c.ExecuteQuery(context.Background(), "db", "T", nil)

	var qe *QueryError
	if errors.As(err, &qe) || !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the provider's error, not a *QueryError", err)
	}
}

// A server that closes the connection after reading the request is hit once: no replay, and none
// after a deadline fires.
func TestNoReplayAfterReset(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)

	for name, call := range map[string]func() error{
		"query": func() error { _, err := c.ExecuteQuery(context.Background(), "db", "T", nil); return err },
		"mgmt":  func() error { _, err := c.ExecuteMgmt(context.Background(), "db", ".show tables", nil); return err },
	} {
		hits.Store(0)
		var qe *QueryError
		if err := call(); !errors.As(err, &qe) {
			t.Fatalf("%s: err = %v, want *QueryError", name, err)
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("%s: server hit %d times, want 1", name, got)
		}
	}
}

func TestNoReplayAfterDeadline(t *testing.T) {
	var hits atomic.Int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits.Add(1)
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	c := newClient(t, srv.URL, WithQueryTimeout(shortDeadline))

	_, err := c.ExecuteQuery(backstopCtx(t), "db", "T", nil)

	var qe *QueryError
	if !errors.As(err, &qe) || hits.Load() != 1 {
		t.Fatalf("err = %v, hits = %d, want *QueryError and one hit", err, hits.Load())
	}
}

type slowProvider struct{ delay time.Duration }

func (p slowProvider) GetToken(ctx context.Context, _ auth.TokenRequest) (auth.AccessToken, error) {
	select {
	case <-time.After(p.delay):
	case <-ctx.Done():
		return auth.AccessToken{}, ctx.Err()
	}
	return auth.AccessToken{Token: "t"}, nil
}

func (p slowProvider) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }

func (p slowProvider) Close() error { return nil }

// The token is fetched before the deadline starts: a slow provider does not eat the budget.
func TestTokenTimeNotCounted(t *testing.T) {
	qsrv, _ := silentServer(t, 0, "[]")
	qc := newClient(t, qsrv.URL, WithQueryTimeout(shortDeadline),
		WithTokenProvider(slowProvider{delay: 3 * shortDeadline}))
	if _, err := qc.ExecuteQuery(backstopCtx(t), "db", "T", nil); err != nil {
		t.Fatalf("query: %v, want success", err)
	}

	msrv, _ := silentServer(t, 0, `{"Tables":[]}`)
	c := newClient(t, msrv.URL, WithManagementTimeout(shortDeadline),
		WithTokenProvider(slowProvider{delay: 3 * shortDeadline}))
	if _, err := c.ExecuteMgmt(backstopCtx(t), "db", ".show tables", nil); err != nil {
		t.Fatalf("mgmt: %v, want success", err)
	}
}

// lateFailProvider fails with err only after the SDK deadline would have fired.
type lateFailProvider struct{ err error }

func (p lateFailProvider) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	time.Sleep(3 * shortDeadline)
	return auth.AccessToken{}, p.err
}

func (p lateFailProvider) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }

func (p lateFailProvider) Close() error { return nil }

// A provider's own deadline error is an auth failure, not the SDK's call deadline.
func TestTokenDeadlineErrorNotTyped(t *testing.T) {
	srv, _ := silentServer(t, 0, "[]")
	c := newClient(t, srv.URL, WithQueryTimeout(shortDeadline), WithManagementTimeout(shortDeadline),
		WithTokenProvider(lateFailProvider{err: context.DeadlineExceeded}))

	for name, call := range map[string]func() error{
		"query": func() error { _, err := c.ExecuteQuery(backstopCtx(t), "db", "T", nil); return err },
		"mgmt":  func() error { _, err := c.ExecuteMgmt(backstopCtx(t), "db", ".show tables", nil); return err },
	} {
		err := call()
		var qe *QueryError
		if errors.As(err, &qe) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s: err = %v, want the plain token error, not a *QueryError", name, err)
		}
	}
}
