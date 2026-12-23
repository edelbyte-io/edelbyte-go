package ingestclient

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"weak"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/ingest/source"
)

// fixedSchemeTokenProvider returns a token under a caller-chosen Authorization scheme,
// e.g. auth.AwsIamScheme rather than the default "Bearer".
type fixedSchemeTokenProvider struct {
	token  string
	scheme string
}

func (p fixedSchemeTokenProvider) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	return auth.AccessToken{Token: p.token, Scheme: p.scheme}, nil
}

func (p fixedSchemeTokenProvider) CacheKeyFor(auth.TokenRequest) auth.CacheKey {
	return auth.CacheKey{}
}

func (p fixedSchemeTokenProvider) Close() error { return nil }

// ---- IngestError.Error ----

func TestIngestError_OmitsEmptyCodeAndStatus(t *testing.T) {
	cause := errors.New("connection reset")
	for _, tc := range []struct {
		err  *IngestError
		want string
	}{
		{&IngestError{StatusCode: 400, Code: "BadRequest", Message: "table not found"}, "edelbyte: table not found (code=BadRequest, status=400)"},
		{&IngestError{StatusCode: 500, Message: "internal error"}, "edelbyte: internal error (status=500)"},
		{&IngestError{Code: "LimitExceeded", Message: "too big"}, "edelbyte: too big (code=LimitExceeded)"},
		{&IngestError{Message: "send failed", Cause: cause}, "edelbyte: send failed: connection reset"},
		{&IngestError{Message: "send failed", Cause: cause, RequestID: "r1"}, "edelbyte: send failed: connection reset (request_id=r1)"},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}

// ---- test helpers: compress a payload in one go ----

// compressBytes compresses data with newCompressWriter; any other compression returns data unchanged.
func compressBytes(data []byte, compression source.IngestionCompression) ([]byte, error) {
	if compression != source.CompressionGZip {
		return data, nil
	}
	var buf bytes.Buffer
	w, err := newCompressWriter(&buf, compression)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(data); err != nil {
		_ = w.Close()
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func gzipBytes(data []byte) ([]byte, error) { return compressBytes(data, source.CompressionGZip) }

// ---- gzipBytes ----

func TestGzipBytes_RoundTrip(t *testing.T) {
	original := []byte(`col1,col2\n1,2\n3,4`)
	compressed, err := gzipBytes(original)
	if err != nil {
		t.Fatalf("gzipBytes error: %v", err)
	}

	r, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read gzip: %v", err)
	}
	if !bytes.Equal(got, original) {
		t.Fatalf("decompressed %q != original %q", got, original)
	}
}

func TestGzipBytes_SmallerThanInput(t *testing.T) {
	// repeated content compresses well
	data := bytes.Repeat([]byte("a,b,c\n"), 100)
	compressed, err := gzipBytes(data)
	if err != nil {
		t.Fatalf("gzipBytes error: %v", err)
	}
	if len(compressed) >= len(data) {
		t.Fatalf("compressed (%d) not smaller than original (%d)", len(compressed), len(data))
	}
}

// ---- errorFromResponse ----

func makeResp(statusCode int, body string) *http.Response {
	return &http.Response{
		StatusCode: statusCode,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// The engine never answers a failed ingest with a JSON envelope: a body that looks like one is text too.
func TestErrorFromResponse_JSONBodyIsText(t *testing.T) {
	const body = `{"error":{"code":"BadRequest","message":"table not found"}}`
	c := &DirectIngestClient{}
	err := c.errorFromResponse(context.Background(), context.Background(), scope{"db", "t"}, makeResp(400, body))

	var ie *IngestError
	if !errors.As(err, &ie) || ie.StatusCode != 400 || ie.Code != "" || ie.ErrorCode() != "" || ie.Message != body {
		t.Fatalf("err = %#v, want the 400 with the body as message and no code", err)
	}
}

func TestErrorFromResponse_PlainText(t *testing.T) {
	c := &DirectIngestClient{}
	err := c.errorFromResponse(context.Background(), context.Background(), scope{"db", "t"}, makeResp(400, "bad request: missing table"))

	ie, ok := err.(*IngestError)
	if !ok {
		t.Fatalf("expected *IngestError, got %T", err)
	}
	if ie.StatusCode != 400 {
		t.Fatalf("status: got %d, want 400", ie.StatusCode)
	}
	if ie.Message != "bad request: missing table" {
		t.Fatalf("message: got %q, want 'bad request: missing table'", ie.Message)
	}
}

func TestErrorFromResponse_EmptyBody(t *testing.T) {
	c := &DirectIngestClient{}
	err := c.errorFromResponse(context.Background(), context.Background(), scope{"db", "t"}, makeResp(500, ""))

	ie, ok := err.(*IngestError)
	if !ok {
		t.Fatalf("expected *IngestError, got %T", err)
	}
	if ie.StatusCode != 500 {
		t.Fatalf("status: got %d, want 500", ie.StatusCode)
	}
	if ie.Message == "" {
		t.Fatal("message should not be empty for empty body response")
	}
}

// errTripwire is an error body that fails if read past 1 MiB: a literal, so the bound itself is pinned.
type errTripwire struct{ n int }

func (b *errTripwire) Read(p []byte) (int, error) {
	if b.n > 1<<20 {
		return 0, errors.New("read past the error-body bound")
	}
	for i := range p {
		p[i] = 'x'
	}
	b.n += len(p)
	return len(p), nil
}

// A failed ingest reads at most the error-body bound and quotes at most that much.
func TestErrorFromResponse_Bounded(t *testing.T) {
	c := &DirectIngestClient{}
	resp := &http.Response{StatusCode: http.StatusBadGateway, Header: http.Header{}, Body: io.NopCloser(&errTripwire{})}
	err := c.errorFromResponse(context.Background(), context.Background(), scope{"db", "t"}, resp)

	var ie *IngestError
	if !errors.As(err, &ie) || ie.StatusCode != http.StatusBadGateway || ie.Cause != nil {
		t.Fatalf("err = %v, want the 502 quoted, not a read failure", err)
	}
	if want := strings.Repeat("x", maxErrorChars) + "… ("; !strings.HasPrefix(ie.Message, want) {
		t.Fatalf("message = %.40q..., want %d chars then the length", ie.Message, maxErrorChars)
	}
}

func TestCompressBytes_DefaultGzip(t *testing.T) {
	data := bytes.Repeat([]byte("a,b\n"), 20)
	compressed, err := compressBytes(data, source.CompressionGZip)
	if err != nil {
		t.Fatalf("compressBytes(gzip) error: %v", err)
	}
	r, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("gzip decompress: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("gzip round-trip mismatch")
	}
}

func TestCompressBytes_None(t *testing.T) {
	data := []byte("raw data")
	got, err := compressBytes(data, source.CompressionNone)
	if err != nil {
		t.Fatalf("compressBytes(none) error: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("CompressionNone should return original data unchanged")
	}
}

// ---- Authorization scheme ----

func TestIngestStream_AuthorizationScheme_DefaultsToBearer(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := NewDirectIngestClient(srv.URL, WithToken("plain-token"))
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}

	src := source.NewStreamSource(strings.NewReader("col1,col2\n1,2\n"), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := c.IngestStream(context.Background(), "db", "test_table", src, IngestOptions{}); err != nil {
		t.Fatalf("IngestStream: %v", err)
	}
	if want := "Bearer plain-token"; got != want {
		t.Fatalf("Authorization = %q, want %q", got, want)
	}
}

func TestIngestStream_AuthorizationScheme_UsesProviderScheme(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	provider := fixedSchemeTokenProvider{token: "proof", scheme: auth.AwsIamScheme}
	c, err := NewDirectIngestClient(srv.URL, WithTokenProvider(provider))
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}

	src := source.NewStreamSource(strings.NewReader("col1,col2\n1,2\n"), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := c.IngestStream(context.Background(), "db", "test_table", src, IngestOptions{}); err != nil {
		t.Fatalf("IngestStream: %v", err)
	}
	if want := auth.AwsIamScheme + " proof"; got != want {
		t.Fatalf("Authorization = %q, want %q", got, want)
	}
}

// An empty token (auth.NoOp, the default provider, also chosen by a nil provider) sends no
// Authorization header, never a bare "Bearer ".
func TestIngestStream_EmptyTokenSendsNoAuthorizationHeader(t *testing.T) {
	for name, opts := range map[string][]ClientOption{
		"default":      nil,
		"nil provider": {WithTokenProvider(nil)},
	} {
		t.Run(name, func(t *testing.T) {
			var got []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = r.Header.Values("Authorization")
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			c, err := NewDirectIngestClient(srv.URL, opts...)
			if err != nil {
				t.Fatalf("NewDirectIngestClient: %v", err)
			}

			src := source.NewStreamSource(strings.NewReader("col1,col2\n1,2\n"), source.IngestionFormatCSV, source.SourceOptions{})
			if _, err := c.IngestStream(context.Background(), "db", "test_table", src, IngestOptions{}); err != nil {
				t.Fatalf("IngestStream: %v", err)
			}
			if len(got) != 0 {
				t.Fatalf("Authorization = %q, want no header", got)
			}
		})
	}
}

// ---- Tracing headers on the ingest path ----

func TestIngestStream_TracingHeaders(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := NewDirectIngestClient(srv.URL)
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}

	src := source.NewStreamSource(strings.NewReader("col1,col2\n1,2\n"), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := c.IngestStream(context.Background(), "db", "test_table", src, IngestOptions{}); err != nil {
		t.Fatalf("IngestStream: %v", err)
	}

	// Auto-generated request-id in the shared EB<lang>.<op>;<uuid> form (EBGO.ingest;...).
	id := got.Get("x-client-request-id")
	if !strings.HasPrefix(id, "EBGO.ingest;") {
		t.Errorf("x-client-request-id = %q, want EBGO.ingest; prefix", id)
	}
}

func ingestHeaders(t *testing.T, opts []ClientOption, callOpts ...IngestOptions) http.Header {
	t.Helper()
	call := IngestOptions{}
	if len(callOpts) > 0 {
		call = callOpts[0]
	}
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := NewDirectIngestClient(srv.URL, opts...)
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}
	src := source.NewStreamSource(strings.NewReader("a,b\n1,2\n"), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := c.IngestStream(context.Background(), "db", "t", src, call); err != nil {
		t.Fatalf("IngestStream: %v", err)
	}
	return got
}

func TestWithClientDetailsSetsAppAndUserHeaders(t *testing.T) {
	// A call that sets every option still gets the client's app and user: nothing per call reaches them.
	everything := IngestOptions{Tag: "job-1", Tracking: TrackingFull, IgnoreFirstRecord: true, ClientRequestID: "caller-1"}
	got := ingestHeaders(t, []ClientOption{WithClientDetails(ClientDetails{App: "studio", User: "jdoe"})}, everything)
	if got.Get("x-ms-app") != "studio" || got.Get("x-ms-user") != "jdoe" {
		t.Errorf("app and user = (%q,%q), want studio and jdoe", got.Get("x-ms-app"), got.Get("x-ms-user"))
	}
	for _, h := range []string{"x-app", "x-user"} {
		if v := got.Values(h); len(v) != 0 {
			t.Errorf("%s = %q, want it not sent", h, v)
		}
	}
}

func TestClientDetailsDefaultToNoAppAndNoUser(t *testing.T) {
	got := ingestHeaders(t, nil)
	for _, h := range []string{"x-ms-app", "x-app", "x-ms-user", "x-user"} {
		if v := got.Values(h); len(v) != 0 {
			t.Errorf("%s = %q by default, want it not sent", h, v)
		}
	}
}

// A gzip writer back in the pool must not keep the body it compressed alive: a body is megabytes and an idle writer
// stays in the pool until the next collections. Eight writers are open at once, so they are eight different writers:
// under the race detector the pool drops some of them, but not all eight.
func TestPooledGzipKeepsNoReferenceToItsBody(t *testing.T) {
	// The bodies and the writers go out of scope here; only the pool may still hold the writers.
	compressed := func() []weak.Pointer[bytes.Buffer] {
		var bodies []weak.Pointer[bytes.Buffer]
		var writers []io.WriteCloser
		for range 8 {
			body := &bytes.Buffer{}
			w, err := newCompressWriter(body, source.CompressionGZip)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = w.Write([]byte("rows"))
			bodies = append(bodies, weak.Make(body))
			writers = append(writers, w)
		}
		for _, w := range writers {
			_ = w.Close()
		}
		return bodies
	}

	bodies := compressed()
	runtime.GC()
	for i, b := range bodies {
		if b.Value() != nil {
			t.Fatalf("body %d is still reachable after its writer was closed", i)
		}
	}
}

// A writer closed twice goes back to the pool once: two ingests must never compress through one writer.
func TestPooledGzipClosedTwiceIsReturnedOnce(t *testing.T) {
	// Each close of a writer that is Put twice leaves a copy in the pool. The race detector drops some Puts, so many
	// writers are closed twice: one copy of one of them is enough to show.
	for range 8 {
		w, err := newCompressWriter(io.Discard, source.CompressionGZip)
		if err != nil {
			t.Fatal(err)
		}
		_ = w.Close()
		_ = w.Close()
	}

	seen := map[any]bool{}
	for range 16 {
		zw := gzipWriters.Get()
		if seen[zw] {
			t.Fatal("one gzip writer came out of the pool twice")
		}
		seen[zw] = true
	}
}

// A read that fails midway still returns the writer: twenty such ingests reuse writers, they do not make twenty.
func TestGzipWritersAreReusedAfterFailedReads(t *testing.T) {
	var made atomic.Int32
	newWriter := gzipWriters.New
	gzipWriters.New = func() any {
		made.Add(1)
		return newWriter()
	}
	t.Cleanup(func() { gzipWriters.New = newWriter })

	c, err := NewDirectIngestClient("http://127.0.0.1:1", WithToken("t"), WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	for range 20 {
		failing := io.MultiReader(strings.NewReader("a,b\n"), readerFunc(func([]byte) (int, error) { return 0, os.ErrClosed }))
		src := source.NewStreamSource(failing, source.IngestionFormatCSV, source.SourceOptions{})
		if _, err := c.IngestStream(context.Background(), "db", "t", src, IngestOptions{}); err == nil {
			t.Fatal("IngestStream: want the read failure")
		}
	}

	// Pooled, one writer serves them all, plus the one in four that the race detector's pool drops (about 5 in all).
	if got := made.Load(); got > 15 {
		t.Errorf("%d writers made for 20 ingests, want them reused", got)
	}
}
