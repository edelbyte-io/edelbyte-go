package ingestclient

import (
	"context"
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
	"go.edelbyte.io/sdk/ingest/source"
)

const (
	shortDeadline = 50 * time.Millisecond
	// backstop ends a call that the SDK deadline should have ended: a regression then fails fast
	// with the caller's own deadline error, not the SDK's, and the assertions catch it.
	backstop = 5 * time.Second
	// holdTime is how long a silent server holds a request, well past backstop.
	holdTime = 10 * time.Second
	// loadDeadline is long enough that a loaded machine cannot expire it by accident.
	loadDeadline = 500 * time.Millisecond
	// largeBody is big enough that the request is still being written when the server closes.
	largeBody = 8 << 20
)

func backstopCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), backstop)
	t.Cleanup(cancel)
	return ctx
}

// errOf is the error of an ingest call, for a test that checks only that.
func errOf(_ IngestionResult, err error) error { return err }

func csvSource() source.IngestionSource {
	return source.NewStreamSource(strings.NewReader("a,b\n1,2\n"), source.IngestionFormatCSV, source.SourceOptions{})
}

// holdingServer holds every request for hold. arrived gets one signal per request that reached it.
func holdingServer(t *testing.T, hold time.Duration) (*httptest.Server, <-chan struct{}) {
	t.Helper()
	release := make(chan struct{})
	arrived := make(chan struct{}, 16)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrived <- struct{}{}
		select {
		case <-time.After(hold):
		case <-release:
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) }) // runs first: frees held handlers so Close returns
	return srv, arrived
}

func TestIngestDeadlineFiresAsIngestError(t *testing.T) {
	srv, _ := holdingServer(t, holdTime)
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true), WithIngestTimeout(shortDeadline))
	if err != nil {
		t.Fatal(err)
	}

	_, err = c.IngestStream(backstopCtx(t), "db", "T", csvSource(), IngestOptions{})

	var ie *IngestError
	if !errors.As(err, &ie) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want *IngestError with DeadlineExceeded cause", err)
	}
	if !strings.Contains(ie.Message, "deadline exceeded (ingest deadline 50ms)") {
		t.Fatalf("message %q lacks \"deadline exceeded (ingest deadline 50ms)\"", ie.Message)
	}
}

func TestIngestDeadlineOffLetsSilentServerFinish(t *testing.T) {
	srv, _ := holdingServer(t, 3*shortDeadline)
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true), WithIngestTimeout(0))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := c.IngestStream(backstopCtx(t), "db", "T", csvSource(), IngestOptions{}); err != nil {
		t.Fatalf("err = %v, want success", err)
	}
}

// The behavioural off test also passes under a long default, so the option values are pinned too.
func TestIngestTimeoutOptionValues(t *testing.T) {
	off, err := NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true), WithIngestTimeout(0))
	if err != nil {
		t.Fatal(err)
	}
	if off.timeout != 0 {
		t.Fatalf("deadline = %v, want zero (off)", off.timeout)
	}

	neg, err := NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true), WithIngestTimeout(-time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if neg.timeout != defaultIngestTimeout {
		t.Fatalf("deadline = %v, want the default kept on a negative value", neg.timeout)
	}
}

func TestIngestDefaultAndSuppliedDeadline(t *testing.T) {
	c, err := NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}
	if c.timeout != 120*time.Second {
		t.Fatalf("deadline = %v, want 120s", c.timeout)
	}

	c, err = NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true), WithHTTPClient(&http.Client{}))
	if err != nil {
		t.Fatal(err)
	}
	if c.timeout != 0 {
		t.Fatalf("deadline = %v, want none on a supplied client", c.timeout)
	}
}

func TestIngestCallerCancelStaysCancel(t *testing.T) {
	srv, arrived := holdingServer(t, holdTime)
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(backstopCtx(t))
	go func() {
		<-arrived
		cancel()
	}()

	_, err = c.IngestStream(ctx, "db", "T", csvSource(), IngestOptions{})

	var ie *IngestError
	if !errors.Is(err, context.Canceled) || errors.As(err, &ie) {
		t.Fatalf("err = %v, want plain context.Canceled, not an IngestError", err)
	}
}

func TestIngestConnectRefusedIsIngestError(t *testing.T) {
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

	_, err = c.IngestStream(context.Background(), "db", "T", csvSource(), IngestOptions{})

	var ie *IngestError
	var oe *net.OpError
	if !errors.As(err, &ie) || !errors.As(err, &oe) {
		t.Fatalf("err = %v, want *IngestError with *net.OpError cause", err)
	}
	if strings.Contains(ie.Message, oe.Error()) {
		t.Fatalf("message %q repeats the cause", ie.Message)
	}
	if !strings.Contains(err.Error(), oe.Error()) {
		t.Fatalf("Error() %q lacks the cause %q", err.Error(), oe.Error())
	}
}

// The token is fetched before the deadline starts: a slow provider does not eat the budget.
func TestIngestTokenTimeNotCounted(t *testing.T) {
	srv, _ := holdingServer(t, 0)
	var hadDeadline atomic.Bool
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true), WithIngestTimeout(loadDeadline),
		WithTokenProvider(slowProvider{delay: 2 * loadDeadline, hadDeadline: &hadDeadline}))
	if err != nil {
		t.Fatal(err)
	}

	// Background has no deadline of its own, so any deadline the provider sees is the SDK's.
	if _, err := c.IngestStream(context.Background(), "db", "T", csvSource(), IngestOptions{}); err != nil {
		t.Fatalf("err = %v, want success", err)
	}
	if hadDeadline.Load() {
		t.Fatal("token fetched under the SDK deadline, want none")
	}
}

// A token failure is an auth failure: it keeps its own type, not an IngestError.
func TestIngestAuthErrorIsNotRetyped(t *testing.T) {
	boom := errors.New("boom")
	c, err := NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true), WithTokenProvider(failingProvider{err: boom}))
	if err != nil {
		t.Fatal(err)
	}

	_, err = c.IngestStream(context.Background(), "db", "T", csvSource(), IngestOptions{})

	var ie *IngestError
	if errors.As(err, &ie) || !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the provider's error, not an *IngestError", err)
	}
}

type failingProvider struct{ err error }

func (p failingProvider) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	return auth.AccessToken{}, p.err
}

func (p failingProvider) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }

func (p failingProvider) Close() error { return nil }

type slowProvider struct {
	delay       time.Duration
	hadDeadline *atomic.Bool
}

func (p slowProvider) GetToken(ctx context.Context, _ auth.TokenRequest) (auth.AccessToken, error) {
	if _, ok := ctx.Deadline(); ok {
		p.hadDeadline.Store(true)
	}
	select {
	case <-time.After(p.delay):
	case <-ctx.Done():
		return auth.AccessToken{}, ctx.Err()
	}
	return auth.AccessToken{Token: "t"}, nil
}

func (p slowProvider) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }

func (p slowProvider) Close() error { return nil }

// A non-2xx response whose body breaks keeps the read error as Cause, not a bare status.
func TestIngestErrorBodyResetKeepsCause(t *testing.T) {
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

	_, err = c.IngestStream(backstopCtx(t), "db", "T", csvSource(), IngestOptions{})

	var ie *IngestError
	if !errors.As(err, &ie) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want *IngestError with io.ErrUnexpectedEOF cause", err)
	}
	if ie.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", ie.StatusCode, http.StatusInternalServerError)
	}
}

// The SDK deadline firing while the error body is read is a deadline failure like any other.
func TestIngestDeadlineMidErrorBody(t *testing.T) {
	release := make(chan struct{})
	flushedAt := make(chan time.Duration, 1)
	start := time.Now()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		flushedAt <- time.Since(start)
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true), WithIngestTimeout(loadDeadline))
	if err != nil {
		t.Fatal(err)
	}

	_, err = c.IngestStream(backstopCtx(t), "db", "T", csvSource(), IngestOptions{})

	var ie *IngestError
	if !errors.As(err, &ie) || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(ie.Message, "deadline exceeded") {
		t.Fatalf("err = %v, want a deadline *IngestError", err)
	}
	if ie.StatusCode != 0 {
		t.Fatalf("status = %d, want 0 for a deadline", ie.StatusCode)
	}
	select {
	case at := <-flushedAt:
		if at >= loadDeadline {
			t.Fatalf("headers and part of the body flushed at %v, after the %v deadline: not mid-body", at, loadDeadline)
		}
	default:
		t.Fatal("handler never flushed the partial body: deadline fired before headers")
	}
}

// A server that closes the connection after reading the request is hit once: no replay, and none
// after a deadline fires. The large body keeps the write in flight when the server closes.
func TestIngestNoReplay(t *testing.T) {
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
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}
	src := source.NewStreamSource(strings.NewReader(strings.Repeat("a,b\n", largeBody/4)), source.IngestionFormatCSV, source.SourceOptions{})

	_, err = c.IngestStream(backstopCtx(t), "db", "T", src, IngestOptions{})

	var ie *IngestError
	if !errors.As(err, &ie) || hits.Load() != 1 {
		t.Fatalf("err = %v, hits = %d, want *IngestError and one hit", err, hits.Load())
	}
}

func TestIngestNoReplayAfterDeadline(t *testing.T) {
	var hits atomic.Int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits.Add(1)
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true), WithIngestTimeout(shortDeadline))
	if err != nil {
		t.Fatal(err)
	}

	_, err = c.IngestStream(backstopCtx(t), "db", "T", csvSource(), IngestOptions{})

	var ie *IngestError
	if !errors.As(err, &ie) || hits.Load() != 1 {
		t.Fatalf("err = %v, hits = %d, want *IngestError and one hit", err, hits.Load())
	}
}

func TestIngestNon2xxThrows(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusBadRequest, http.StatusInternalServerError} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if status == http.StatusFound {
				w.Header().Set("Location", "http://127.0.0.1:1/")
			}
			w.WriteHeader(status)
		}))
		c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true))
		if err != nil {
			t.Fatal(err)
		}

		_, err = c.IngestStream(context.Background(), "db", "T", csvSource(), IngestOptions{})
		srv.Close()

		var ie *IngestError
		if !errors.As(err, &ie) || ie.StatusCode != status {
			t.Fatalf("status %d: err = %v, want *IngestError with that status", status, err)
		}
	}
}
