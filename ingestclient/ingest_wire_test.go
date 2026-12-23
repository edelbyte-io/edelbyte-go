package ingestclient

// Ingest wire conformance (INGEST-15 to INGEST-17b), driven by manifest.ingestWire against a
// scripted loopback server.

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/ingest/source"
)

type wireManifest struct {
	Fixtures struct {
		Avro struct {
			File   string `json:"file"`
			SHA256 string `json:"sha256"`
		} `json:"avro"`
	} `json:"fixtures"`
	Policy struct {
		FailingOrdinal         int               `json:"failingOrdinal"`
		ClientTimeoutMillis    int               `json:"clientTimeoutMillis"`
		DelaySeconds           int               `json:"delaySeconds"`
		EarlyAnswerSourceBytes int64             `json:"earlyAnswerSourceBytes"`
		RequestIDPrefixes      map[string]string `json:"requestIdPrefixes"`
	} `json:"policy"`
	Tables struct {
		OK   string `json:"ok"`
		Fail string `json:"fail"`
	} `json:"tables"`
	Sources []struct {
		Index int    `json:"index"`
		File  string `json:"file"`
	} `json:"sources"`
}

func loadWire(t *testing.T) (wireManifest, string) {
	t.Helper()
	dir := findConformanceDir(t)
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		IngestWire wireManifest `json:"ingestWire"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m.IngestWire, dir
}

// answer is one scripted reaction.
type answer struct {
	status  int
	body    string
	headers map[string]string
	reset   bool
	delay   time.Duration
	hold    bool
	// beforeBody answers from the headers, before the body is read, then closes the connection.
	beforeBody bool
}

// rule matches on table or ordinal (0 = any) and answers.
type rule struct {
	table   string
	ordinal int
	answer  answer
}

// record is what the server saw for one request.
type record struct {
	ordinal       int
	database      string
	table         string
	data          []byte // first maxKept bytes of the data part
	dataLen       int64
	propsFirst    bool
	propsRaw      string
	compression   string
	format        string // properties.format
	contentLength string // header value, "" when absent
	declaredLen   int64  // r.ContentLength
	chunked       bool
	bodyLen       int64
	accepted      bool
	clientLeft    bool
	requestID     string // x-client-request-id header
	id            string // properties.id
	dataEncoding  string // Content-Encoding of the data part
}

const maxKept = 1 << 20

type scriptedServer struct {
	t       *testing.T
	srv     *httptest.Server
	mu      sync.Mutex
	rules   []rule
	recs    []record
	arrived chan int
	rel     chan struct{}
}

func newScriptedServer(t *testing.T, rules ...rule) *scriptedServer {
	t.Helper()
	s := &scriptedServer{t: t, rules: rules, arrived: make(chan int, 64), rel: make(chan struct{})}
	s.srv = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.srv.Close)
	t.Cleanup(s.release) // runs first: frees held handlers so Close returns
	return s
}

func (s *scriptedServer) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.rel:
	default:
		close(s.rel)
	}
}

func (s *scriptedServer) handle(w http.ResponseWriter, r *http.Request) {
	rec := record{
		contentLength: r.Header.Get("Content-Length"),
		declaredLen:   r.ContentLength,
		chunked:       len(r.TransferEncoding) > 0,
		requestID:     r.Header.Get("x-client-request-id"),
	}
	s.mu.Lock()
	for _, ru := range s.rules {
		if ru.answer.beforeBody && ru.ordinal == len(s.recs)+1 {
			rec.ordinal = ru.ordinal
			s.recs = append(s.recs, rec)
			s.mu.Unlock()
			s.arrived <- rec.ordinal
			w.Header().Set("Connection", "close")
			w.WriteHeader(ru.answer.status)
			return
		}
	}
	s.mu.Unlock()
	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	cr := &countingReader{r: r.Body}
	mr := multipart.NewReader(cr, params["boundary"])
	sawData := false
	for {
		p, err := mr.NextPart()
		if err != nil {
			break
		}
		switch p.FormName() {
		case "properties":
			b, _ := io.ReadAll(p)
			rec.propsRaw = string(b)
			rec.propsFirst = !sawData
			var props struct {
				Database    string `json:"database"`
				Table       string `json:"table"`
				Compression string `json:"compression"`
				Format      string `json:"format"`
				ID          string `json:"id"`
			}
			_ = json.Unmarshal(b, &props)
			rec.database, rec.table, rec.compression, rec.format, rec.id = props.Database, props.Table, props.Compression, props.Format, props.ID
		case "data":
			sawData = true
			rec.dataEncoding = p.Header.Get("Content-Encoding")
			var kept bytes.Buffer
			n, _ := io.Copy(&limitedSink{buf: &kept, max: maxKept}, p)
			rec.data, rec.dataLen = kept.Bytes(), n
		}
	}
	_, _ = io.Copy(io.Discard, cr)
	rec.bodyLen = cr.n

	s.mu.Lock()
	rec.ordinal = len(s.recs) + 1
	var ans answer
	ans.status = 200
	for _, ru := range s.rules {
		if (ru.table != "" && ru.table == rec.table) || (ru.ordinal != 0 && ru.ordinal == rec.ordinal) {
			ans = ru.answer
			break
		}
	}
	s.recs = append(s.recs, rec)
	idx := len(s.recs) - 1
	s.mu.Unlock()
	s.arrived <- rec.ordinal

	finish := func(accepted, left bool) {
		s.mu.Lock()
		s.recs[idx].accepted, s.recs[idx].clientLeft = accepted, left
		s.mu.Unlock()
	}
	switch {
	case ans.hold:
		select {
		case <-r.Context().Done():
			finish(false, true)
			return
		case <-s.rel:
		}
		finish(true, false)
		w.WriteHeader(200)
	case ans.reset:
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.(*net.TCPConn).SetLinger(0)
			_ = conn.Close()
		}
		finish(false, false)
	default:
		if ans.delay > 0 {
			select {
			case <-time.After(ans.delay):
			case <-r.Context().Done():
				finish(false, true)
				return
			}
		}
		for k, v := range ans.headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(ans.status)
		_, _ = io.WriteString(w, ans.body)
		finish(ans.status >= 200 && ans.status < 300, false)
	}
}

func (s *scriptedServer) requests() []record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]record(nil), s.recs...)
}

func (s *scriptedServer) accepted() int {
	n := 0
	for _, r := range s.requests() {
		if r.accepted {
			n++
		}
	}
	return n
}

func (s *scriptedServer) waitFor(ordinal int) {
	s.t.Helper()
	select {
	case n := <-s.arrived:
		if n != ordinal {
			s.t.Fatalf("request %d arrived, want %d", n, ordinal)
		}
	case <-time.After(10 * time.Second):
		s.t.Fatalf("request %d never arrived", ordinal)
	}
}

// waitForOK is waitFor without t.Fatalf, for goroutines other than the test's own.
func (s *scriptedServer) waitForOK(ordinal int) bool {
	select {
	case n := <-s.arrived:
		return n == ordinal
	case <-time.After(10 * time.Second):
		return false
	}
}

// lateCtx is a context that ends on demand with the given error, so a test can start a "deadline"
// at a moment of its choosing. It is not a std cancelCtx, so children see its Err.
type lateCtx struct {
	done chan struct{}
	once sync.Once
	mu   sync.Mutex
	err  error
}

func newLateCtx() *lateCtx { return &lateCtx{done: make(chan struct{})} }

func (l *lateCtx) Deadline() (time.Time, bool) { return time.Time{}, false }
func (l *lateCtx) Done() <-chan struct{}       { return l.done }
func (l *lateCtx) Value(any) any               { return nil }
func (l *lateCtx) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

func (l *lateCtx) fire(err error) {
	l.once.Do(func() {
		l.mu.Lock()
		l.err = err
		l.mu.Unlock()
		close(l.done)
	})
}

func (l *lateCtx) stop() { l.fire(context.Canceled) }

func (s *scriptedServer) client(t *testing.T, opts ...ClientOption) *DirectIngestClient {
	t.Helper()
	opts = append([]ClientOption{WithTrustAll(true), WithRetryPolicy(NoRetry())}, opts...)
	c, err := NewDirectIngestClient(s.srv.URL, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// limitedSink keeps the first max bytes and discards the rest.
type limitedSink struct {
	buf *bytes.Buffer
	max int
}

func (l *limitedSink) Write(p []byte) (int, error) {
	if room := l.max - l.buf.Len(); room > 0 {
		l.buf.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

// patternReader yields n bytes of a repeating pattern without holding them in memory.
type patternReader struct {
	left int64
	pat  []byte
	off  int
}

func (p *patternReader) Read(b []byte) (int, error) {
	if p.left <= 0 {
		return 0, io.EOF
	}
	n := 0
	for n < len(b) && p.left > 0 {
		c := copy(b[n:], p.pat[p.off:])
		if int64(c) > p.left {
			c = int(p.left)
		}
		n += c
		p.left -= int64(c)
		p.off = (p.off + c) % len(p.pat)
	}
	return n, nil
}

func fixtureBytes(t *testing.T, dir string, file string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, file))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func gunzip(t *testing.T, b []byte) []byte {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		t.Fatalf("gunzip: %v", err)
	}
	out, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("gunzip: %v", err)
	}
	return out
}

// logLines keeps every record the default slog logger gets, at every level, as its message and attributes.
// A test installs it with captureLogs and restores the previous logger when it ends.
type logLines struct {
	mu    sync.Mutex
	lines []string
}

func captureLogs(t *testing.T) *logLines {
	t.Helper()
	l := &logLines{}
	old := slog.Default()
	slog.SetDefault(slog.New(l))
	t.Cleanup(func() { slog.SetDefault(old) })
	return l
}

func (l *logLines) Enabled(context.Context, slog.Level) bool { return true }
func (l *logLines) Handle(_ context.Context, r slog.Record) error {
	attrs := map[string]string{}
	r.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value.String(); return true })
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprint(r.Message, attrs))
	return nil
}
func (l *logLines) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *logLines) WithGroup(string) slog.Handler      { return l }

// mustNotContain fails for every logged line that carries one of the leaked values.
func (l *logLines) mustNotContain(t *testing.T, leaks ...string) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		for _, leak := range leaks {
			if leak != "" && strings.Contains(line, leak) {
				t.Errorf("a log line carries %q: %s", leak, line)
			}
		}
	}
}

func csvStream(s string) source.IngestionSource {
	return source.NewStreamSource(strings.NewReader(s), source.IngestionFormatCSV, source.SourceOptions{})
}

// ---------------------------------------------------------------- INGEST-15

func TestWire_INGEST15_AnyTwoXXIsSuccess(t *testing.T) {
	m, _ := loadWire(t)
	ok := []answer{
		{status: 200},
		{status: 202, body: ""},
		{status: 202, body: "queued"},
		{status: 202, headers: map[string]string{"Location": "/status/1"}},
	}
	for i, a := range ok {
		t.Run(fmt.Sprintf("success_%d_%d", i, a.status), func(t *testing.T) {
			s := newScriptedServer(t, rule{table: m.Tables.OK, answer: a})
			_, err := s.client(t).IngestStream(context.Background(), "db", m.Tables.OK, csvStream("a,b\n1,2\n"), IngestOptions{})
			if err != nil {
				t.Fatalf("status %d: err = %v, want success", a.status, err)
			}
			if n := len(s.requests()); n != 1 {
				t.Fatalf("requests = %d, want 1", n)
			}
		})
	}
	for _, status := range []int{301, 400} {
		t.Run(fmt.Sprintf("failure_%d", status), func(t *testing.T) {
			s := newScriptedServer(t, rule{table: m.Tables.OK, answer: answer{status: status, body: "no"}})
			_, err := s.client(t).IngestStream(context.Background(), "db", m.Tables.OK, csvStream("a,b\n1,2\n"), IngestOptions{})
			var ie *IngestError
			if !errors.As(err, &ie) || ie.StatusCode != status {
				t.Fatalf("err = %v, want IngestError with status %d", err, status)
			}
			if n := len(s.requests()); n != 1 {
				t.Fatalf("requests = %d, want 1", n)
			}
		})
	}
}

// ---------------------------------------------------------------- INGEST-16

func TestWire_INGEST16_ContentLengthNeverChunked(t *testing.T) {
	m, dir := loadWire(t)
	plain := fixtureBytes(t, dir, m.Sources[2].File)
	// The compression is the declared one: gzip is data already compressed, sent unchanged; none is
	// gzipped by the client.
	gzipped, err := gzipBytes(plain)
	if err != nil {
		t.Fatal(err)
	}
	for _, comp := range []source.IngestionCompression{source.CompressionGZip, source.CompressionNone} {
		payload := plain
		if comp == source.CompressionGZip {
			payload = gzipped
		}
		path := filepath.Join(t.TempDir(), "p.csv")
		if err := os.WriteFile(path, payload, 0o600); err != nil {
			t.Fatal(err)
		}
		kinds := map[string]func() source.IngestionSource{
			"bytes": func() source.IngestionSource {
				return source.NewStreamSource(bytes.NewReader(payload), source.IngestionFormatCSV, source.SourceOptions{Compression: comp})
			},
			"file": func() source.IngestionSource {
				return source.NewFileSource(path, source.IngestionFormatCSV, source.SourceOptions{Compression: comp})
			},
			"stream": func() source.IngestionSource {
				return source.NewStreamSource(io.MultiReader(bytes.NewReader(payload)), source.IngestionFormatCSV, source.SourceOptions{Compression: comp})
			},
		}
		for kind, mk := range kinds {
			t.Run(kind+"_"+string(comp), func(t *testing.T) {
				s := newScriptedServer(t)
				if _, err := s.client(t).IngestStream(context.Background(), "db", m.Tables.OK, mk(), IngestOptions{}); err != nil {
					t.Fatal(err)
				}
				recs := s.requests()
				if len(recs) != 1 {
					t.Fatalf("requests = %d, want 1", len(recs))
				}
				r := recs[0]
				if r.chunked {
					t.Fatal("Transfer-Encoding present, want a Content-Length body")
				}
				if r.contentLength == "" || r.declaredLen != r.bodyLen {
					t.Fatalf("Content-Length %q (declared %d), body %d bytes", r.contentLength, r.declaredLen, r.bodyLen)
				}
				if comp == source.CompressionGZip && !bytes.Equal(r.data, gzipped) {
					t.Fatalf("declared gzip data was changed")
				}
				// Either way the data part is gzip of the fixture.
				if !bytes.Equal(gunzip(t, r.data), plain) {
					t.Fatalf("data part differs from the fixture")
				}
			})
		}
	}
}

// INGEST-20: gzip iff the declared compression is none and the format is not avro; a
// declared gzip is sent unchanged and declared; a file infers the declaration from
// its extension; nothing is sniffed. Each case pins the wire flag and properties.compression together.
func TestWire_INGEST20_CompressionRule(t *testing.T) {
	m, dir := loadWire(t)
	plain := fixtureBytes(t, dir, m.Sources[0].File)
	gz, _ := gzipBytes(plain)
	avro := fixtureBytes(t, dir, m.Fixtures.Avro.File)
	if sum := sha256.Sum256(avro); hex.EncodeToString(sum[:]) != m.Fixtures.Avro.SHA256 {
		t.Fatalf("avro fixture sha256 = %x, want %s", sum, m.Fixtures.Avro.SHA256)
	}
	file := func(name string, data []byte, f source.IngestionFormat, c ...source.IngestionCompression) source.IngestionSource {
		var o source.SourceOptions
		if len(c) > 0 {
			o.Compression = c[0]
		}
		p := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return source.NewFileSource(p, f, o)
	}
	stream := func(data []byte, f source.IngestionFormat, c ...source.IngestionCompression) source.IngestionSource {
		var o source.SourceOptions
		if len(c) > 0 {
			o.Compression = c[0]
		}
		return source.NewStreamSource(bytes.NewReader(data), f, o)
	}
	for _, tc := range []struct {
		name     string
		src      source.IngestionSource
		wantComp string // properties.compression, "" = absent
		gzipped  bool   // gzipped by the client: Content-Encoding on the data part
		want     []byte // the data part on the wire, after one gunzip when gzipped
	}{
		{"none+csv", stream(plain, source.IngestionFormatCSV), "gzip", true, plain},
		{"none+csv explicit", stream(plain, source.IngestionFormatCSV, source.CompressionNone), "gzip", true, plain},
		{"none+bson", stream(plain, source.IngestionFormatBson), "gzip", true, plain},
		{"none+avro stream", stream(avro, source.IngestionFormatAvro), "", false, avro},
		{"none+avro file", file("x.avro", avro, source.IngestionFormatAvro), "", false, avro},
		{"declared gzip", stream(gz, source.IngestionFormatCSV, source.CompressionGZip), "gzip", false, gz},
		{"declared gzip+avro", stream(gz, source.IngestionFormatAvro, source.CompressionGZip), "gzip", false, gz},
		{"file x.csv.gz", file("x.csv.gz", gz, source.IngestionFormatCSV), "gzip", false, gz},
		// A value on the source replaces the extension, as in Java.
		{"file x.csv.gz declared none", file("y.csv.gz", plain, source.IngestionFormatCSV, source.CompressionNone), "gzip", true, plain},
		// No sniffing: gzip bytes declared none are gzipped again.
		{"gzip bytes declared none", stream(gz, source.IngestionFormatCSV), "gzip", true, gz},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newScriptedServer(t)
			if _, err := s.client(t).IngestStream(context.Background(), "db", m.Tables.OK, tc.src, IngestOptions{}); err != nil {
				t.Fatal(err)
			}
			r := s.requests()[0]
			if r.compression != tc.wantComp {
				t.Fatalf("properties.compression = %q, want %q", r.compression, tc.wantComp)
			}
			if (r.dataEncoding == "gzip") != tc.gzipped {
				t.Fatalf("data part Content-Encoding = %q, want gzip=%v", r.dataEncoding, tc.gzipped)
			}
			if tc.name == "none+bson" && r.format != "bson" {
				t.Fatalf("properties.format = %q, want bson", r.format)
			}
			got := r.data
			if tc.gzipped {
				got = gunzip(t, got) // exactly one gzip layer
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("data part (%d bytes) differs from the input (%d bytes)", len(got), len(tc.want))
			}
		})
	}
	// Every supported format: a text format is gzipped exactly once in transit; avro, already
	// compressed in its blocks, and any declared compression go out unchanged.
	for _, f := range supportedFormats {
		in := plain
		if f == source.IngestionFormatAvro {
			in = avro
		}
		gzIn, _ := gzipBytes(in)
		for _, tc := range []struct {
			name     string
			src      source.IngestionSource
			wantComp string
			gzipped  bool
			want     []byte
		}{
			{"none", stream(in, f), "gzip", true, in},
			{"declared gzip", stream(gzIn, f, source.CompressionGZip), "gzip", false, gzIn},
			{"file .gz", file("x."+string(f)+".gz", gzIn, f), "gzip", false, gzIn},
		} {
			if f == source.IngestionFormatAvro && tc.name == "none" {
				tc.wantComp, tc.gzipped = "", false
			}
			t.Run(string(f)+" "+tc.name, func(t *testing.T) {
				s := newScriptedServer(t)
				if _, err := s.client(t).IngestStream(context.Background(), "db", m.Tables.OK, tc.src, IngestOptions{}); err != nil {
					t.Fatal(err)
				}
				r := s.requests()[0]
				if r.compression != tc.wantComp || (r.dataEncoding == "gzip") != tc.gzipped {
					t.Fatalf("properties.compression = %q, Content-Encoding = %q; want %q, gzip=%v",
						r.compression, r.dataEncoding, tc.wantComp, tc.gzipped)
				}
				got := r.data
				if tc.gzipped {
					got = gunzip(t, got)
				}
				if !bytes.Equal(got, tc.want) {
					t.Fatalf("data part (%d bytes) differs from the input (%d bytes)", len(got), len(tc.want))
				}
			})
		}
	}
	t.Run("an unknown compression fails before any request", func(t *testing.T) {
		s := newScriptedServer(t)
		_, err := s.client(t).IngestStream(context.Background(), "db", m.Tables.OK, stream(plain, source.IngestionFormatCSV, "snappy"), IngestOptions{})
		var ie *IngestError
		if !errors.As(err, &ie) || !refused(ie) || len(s.requests()) != 0 {
			t.Fatalf("err = %T %v, requests = %d", err, err, len(s.requests()))
		}
	})
}

// INGEST-25: a body the client compresses decompresses to the source and is gzip at the fastest level, which Go's
// writer marks with XFL = 4.
func TestWire_INGEST25_ACompressedBodyIsGzipAtLevelOne(t *testing.T) {
	m, dir := loadWire(t)
	cm, _ := loadConcurrency(t)
	plain := fixtureBytes(t, dir, m.Sources[0].File)
	s := newScriptedServer(t)
	src := source.NewStreamSource(bytes.NewReader(plain), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := s.client(t).IngestStream(context.Background(), "db", m.Tables.OK, src, IngestOptions{}); err != nil {
		t.Fatal(err)
	}

	r := s.requests()[0]
	if !bytes.Equal(gunzip(t, r.data), plain) {
		t.Fatal("the data part does not decompress to the source")
	}
	if xfl := r.data[8]; xfl != cm.Gzip.XFL {
		t.Errorf("gzip header XFL = %d, want %d (level 1)", xfl, cm.Gzip.XFL)
	}
}

func TestWire_INGEST16a_EarlyAnswerReachesTheCaller(t *testing.T) {
	m, _ := loadWire(t)
	s := newScriptedServer(t, rule{ordinal: 1, answer: answer{status: 413, beforeBody: true}})
	src := source.NewStreamSource(&patternReader{left: m.Policy.EarlyAnswerSourceBytes, pat: []byte("a,b\n")}, source.IngestionFormatAvro, source.SourceOptions{Compression: source.CompressionGZip})
	_, err := s.client(t, WithIngestTimeout(5*time.Minute)).IngestStream(context.Background(), "db", m.Tables.OK, src, IngestOptions{})
	var ie *IngestError
	if !errors.As(err, &ie) || ie.StatusCode != 413 || ie.Origin() != OriginService || !ie.Permanent() {
		t.Fatalf("err = %v, want a permanent service IngestError with status 413", err)
	}
	if n := len(s.requests()); n != 1 {
		t.Fatalf("requests = %d, want 1", n)
	}
}

// ---------------------------------------------------------------- INGEST-17

func TestWire_INGEST17_LoopOneFailureLeavesTheRest(t *testing.T) {
	m, dir := loadWire(t)
	delay := time.Duration(m.Policy.DelaySeconds) * time.Second
	failures := map[string]answer{
		"400":      {status: 400, body: "rejected"},
		"503":      {status: 503, body: "busy"},
		"redirect": {status: 301, body: "moved", headers: map[string]string{"Location": "https://user:pw@host.example/next?token=abc#frag"}},
		"reset":    {reset: true},
		"timeout":  {delay: delay, status: 200},
	}
	for name, fail := range failures {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			s := newScriptedServer(t, rule{ordinal: m.Policy.FailingOrdinal, answer: fail})
			c := s.client(t, WithToken("sekret-token-xyz"), WithIngestTimeout(time.Duration(m.Policy.ClientTimeoutMillis)*time.Millisecond))
			var errs []error
			for _, src := range m.Sources {
				data := fixtureBytes(t, dir, src.File)
				errs = append(errs, errOf(c.IngestStream(context.Background(), "db", m.Tables.OK, source.NewStreamSource(bytes.NewReader(data), source.IngestionFormatCSV, source.SourceOptions{}), IngestOptions{})))
			}
			for i, err := range errs {
				if failed := i+1 == m.Policy.FailingOrdinal; failed != (err != nil) {
					t.Fatalf("source %d: err = %v", i+1, err)
				}
			}
			if got := len(s.requests()); got != 5 {
				t.Fatalf("requests = %d, want 5", got)
			}
			if got := s.accepted(); got != 4 {
				t.Fatalf("sources on the server = %d, want 4", got)
			}
			var ie *IngestError
			err := errs[m.Policy.FailingOrdinal-1]
			if !errors.As(err, &ie) {
				t.Fatalf("err = %v, want IngestError", err)
			}
			switch name {
			case "400", "503":
				if ie.StatusCode != fail.status || !strings.Contains(ie.Message, fail.body) {
					t.Fatalf("err = %v, want status %d and text %q", err, fail.status, fail.body)
				}
			case "redirect":
				if ie.StatusCode != 301 {
					t.Fatalf("err = %v, want status 301", err)
				}
			case "reset":
				if ie.StatusCode != 0 || ie.Cause == nil {
					t.Fatalf("err = %v, want a cause and no status", err)
				}
			case "timeout":
				if ie.StatusCode != 0 || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("err = %v, want the timeout cause and no status", err)
				}
			}
			// No line carries the token or the redirect's userinfo, query or fragment.
			logs.mustNotContain(t, "sekret-token-xyz", "user:pw", "token=abc", "#frag")
		})
	}
}

func TestWire_INGEST17a_FailedSourceResendsByteForByte(t *testing.T) {
	m, dir := loadWire(t)
	want := fixtureBytes(t, dir, m.Sources[0].File)
	path := filepath.Join(dir, m.Sources[0].File)
	for _, kind := range []string{"file", "bytes"} {
		t.Run(kind, func(t *testing.T) {
			s := newScriptedServer(t, rule{ordinal: 1, answer: answer{status: 503, body: "busy"}})
			c := s.client(t)
			mk := func() source.IngestionSource {
				if kind == "file" {
					return source.NewFileSource(path, source.IngestionFormatAvro, source.SourceOptions{})
				}
				return source.NewStreamSource(bytes.NewReader(want), source.IngestionFormatAvro, source.SourceOptions{})
			}
			if _, err := c.IngestStream(context.Background(), "db", m.Tables.OK, mk(), IngestOptions{}); err == nil {
				t.Fatal("first call: want failure")
			}
			// A file source is sent again as is; an in-memory one from the same bytes.
			again := mk()
			if kind == "file" {
				again = source.NewFileSource(path, source.IngestionFormatAvro, source.SourceOptions{})
			}
			if _, err := c.IngestStream(context.Background(), "db", m.Tables.OK, again, IngestOptions{}); err != nil {
				t.Fatal(err)
			}
			recs := s.requests()
			if len(recs) != 2 || !bytes.Equal(recs[0].data, want) || !bytes.Equal(recs[1].data, want) {
				t.Fatalf("requests = %d, data differs from fixture", len(recs))
			}
		})
	}
	t.Run("same file source twice", func(t *testing.T) {
		s := newScriptedServer(t, rule{ordinal: 1, answer: answer{status: 503}})
		c := s.client(t)
		src := source.NewFileSource(path, source.IngestionFormatAvro, source.SourceOptions{})
		_, _ = c.IngestStream(context.Background(), "db", m.Tables.OK, src, IngestOptions{})
		if _, err := c.IngestStream(context.Background(), "db", m.Tables.OK, src, IngestOptions{}); err != nil {
			t.Fatal(err)
		}
		if recs := s.requests(); len(recs) != 2 || !bytes.Equal(recs[1].data, want) {
			t.Fatalf("resend differs from the fixture")
		}
	})
}

// ---------------------------------------------------------------- INGEST-17b

func TestWire_INGEST17b_CancelPropagatesUnchanged(t *testing.T) {
	m, dir := loadWire(t)
	for _, name := range []string{"contextCancel", "contextDeadline"} {
		t.Run(name, func(t *testing.T) {
			s := newScriptedServer(t, rule{ordinal: 2, answer: answer{hold: true}})
			c := s.client(t)
			send := func(ctx context.Context, i int) error {
				data := fixtureBytes(t, dir, m.Sources[i].File)
				return errOf(c.IngestStream(ctx, "db", m.Tables.OK, source.NewStreamSource(bytes.NewReader(data), source.IngestionFormatCSV, source.SourceOptions{}), IngestOptions{}))
			}
			if err := send(context.Background(), 0); err != nil {
				t.Fatalf("1st call: %v", err)
			}
			s.waitFor(1)
			// Both end only after the 2nd request has arrived: the deadline is started by the arrival,
			// not by the call, so a slow machine cannot fire it before the request is on the wire.
			ctx := newLateCtx()
			defer ctx.stop()
			want := context.Canceled
			if name == "contextDeadline" {
				want = context.DeadlineExceeded
			}
			go func() {
				if !s.waitForOK(2) {
					return
				}
				if name == "contextDeadline" {
					time.Sleep(300 * time.Millisecond)
					ctx.fire(context.DeadlineExceeded)
					return
				}
				ctx.fire(context.Canceled)
			}()
			err := send(ctx, 1)
			var ie *IngestError
			if !errors.Is(err, want) || errors.As(err, &ie) {
				t.Fatalf("2nd call err = %v, want the caller's %v, not an IngestError", err, want)
			}
			if n := len(s.requests()); n != 2 {
				t.Fatalf("requests = %d, want 2 (no retry)", n)
			}
		})
	}
}

// ---------------------------------------------------------------- source handling

type closeSpy struct {
	io.Reader
	closed bool
}

func (c *closeSpy) Close() error { c.closed = true; return nil }

func TestWire_CallersStreamIsNotClosed(t *testing.T) {
	s := newScriptedServer(t)
	spy := &closeSpy{Reader: strings.NewReader("a,b\n1,2\n")}
	if _, err := s.client(t).IngestStream(context.Background(), "db", "t", source.NewStreamSource(spy, source.IngestionFormatCSV, source.SourceOptions{}), IngestOptions{}); err != nil {
		t.Fatal(err)
	}
	if spy.closed {
		t.Fatal("the client closed the caller's stream")
	}
}

func TestWire_INGEST18_UnreadableSourceFailsThatCallOnly(t *testing.T) {
	missing := source.NewFileSource(filepath.Join(t.TempDir(), "nope.csv"), source.IngestionFormatCSV, source.SourceOptions{})
	closed := io.NopCloser(strings.NewReader("a,b\n"))
	_ = closed.Close()
	for name, src := range map[string]source.IngestionSource{
		"missingFile": missing,
		"closedStream": source.NewStreamSource(readerFunc(func([]byte) (int, error) { return 0, os.ErrClosed }),
			source.IngestionFormatCSV, source.SourceOptions{}),
		// Some of it was gzipped before the read failed: the next body must carry none of it.
		"failsMidRead": source.NewStreamSource(io.MultiReader(strings.NewReader(strings.Repeat("a,b\n", 1000)),
			readerFunc(func([]byte) (int, error) { return 0, os.ErrClosed })), source.IngestionFormatCSV, source.SourceOptions{}),
	} {
		t.Run(name, func(t *testing.T) {
			s := newScriptedServer(t)
			tokens := &tokenCountingProvider{TokenProvider: auth.NewStaticTokenProvider("tok")}
			c := s.client(t, WithTokenProvider(tokens))
			_, err := c.IngestStream(context.Background(), "db", "t", src, IngestOptions{})
			var ie *IngestError
			if !errors.As(err, &ie) || ie.Cause == nil || !refused(ie) || !strings.HasPrefix(ie.Message, "Ingest rejected: ") {
				t.Fatalf("err = %v, want a refusal 'Ingest rejected: ...' with the cause", err)
			}
			if n, k := len(s.requests()), tokens.calls.Load(); n != 0 || k != 0 {
				t.Fatalf("requests = %d, tokens = %d, want 0 and 0", n, k)
			}
			if _, err := c.IngestStream(context.Background(), "db", "t", csvStream("a,b\n1,2\n"), IngestOptions{}); err != nil {
				t.Fatalf("next call: %v", err)
			}
			if got := gunzip(t, s.requests()[0].data); string(got) != "a,b\n1,2\n" {
				t.Fatalf("next call sent %q, want its own source", got)
			}
		})
	}
}

type timeoutReader struct{ err error }

func (r timeoutReader) Read([]byte) (int, error) { return 0, r.err }

type netTimeout struct{}

func (netTimeout) Error() string   { return "i/o timeout" }
func (netTimeout) Timeout() bool   { return true }
func (netTimeout) Temporary() bool { return true }

func TestWire_SourceReadTimeoutFailsThatCallOnly(t *testing.T) {
	for name, cause := range map[string]error{"net timeout": netTimeout{}, "deadline exceeded": context.DeadlineExceeded} {
		t.Run(name, func(t *testing.T) {
			s := newScriptedServer(t)
			c := s.client(t)
			src := source.NewStreamSource(timeoutReader{cause}, source.IngestionFormatCSV, source.SourceOptions{})
			_, err := c.IngestStream(context.Background(), "db", "t", src, IngestOptions{})
			var ie *IngestError
			if !errors.As(err, &ie) || ie.Cause == nil {
				t.Fatalf("err = %v, want an IngestError (a source timeout is not the caller's cancellation)", err)
			}
			if n := len(s.requests()); n != 0 {
				t.Fatalf("requests = %d, want 0", n)
			}
			if _, err := c.IngestStream(context.Background(), "db", "t", csvStream("a,b\n1,2\n"), IngestOptions{}); err != nil {
				t.Fatalf("next call: %v", err)
			}
		})
	}
}

func TestWire_CancelledCallerWhileReadingSourcePropagates(t *testing.T) {
	s := newScriptedServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	src := source.NewStreamSource(readerFunc(func([]byte) (int, error) {
		cancel()
		return 0, context.Canceled
	}), source.IngestionFormatCSV, source.SourceOptions{})
	_, err := s.client(t).IngestStream(ctx, "db", "t", src, IngestOptions{})
	var ie *IngestError
	if !errors.Is(err, context.Canceled) || errors.As(err, &ie) {
		t.Fatalf("err = %v, want the caller's context.Canceled, not an IngestError", err)
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// A response whose body ends before its Content-Length is still reported with the server's status.
func TestWire_UnreadableErrorBodyKeepsTheStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(500)
		_, _ = io.WriteString(w, "part")
		conn, _, _ := w.(http.Hijacker).Hijack()
		_ = conn.Close()
	}))
	defer srv.Close()
	logs := captureLogs(t)
	c, err := NewDirectIngestClient(srv.URL, WithTrustAll(true), WithToken("sekret-token-xyz"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_, err = c.IngestStream(context.Background(), "db", "T", csvStream("PAYLOADMARK,1\n"), IngestOptions{})
	var ie *IngestError
	if !errors.As(err, &ie) || ie.StatusCode != 500 {
		t.Fatalf("err = %v, want an IngestError with status 500", err)
	}
	logs.mustNotContain(t, "sekret-token-xyz", "PAYLOADMARK")
}

// ---------------------------------------------------------------- INGEST-19

// tokenCountingProvider counts the tokens asked for.
type tokenCountingProvider struct {
	auth.TokenProvider
	calls atomic.Int32
}

func (p *tokenCountingProvider) GetToken(ctx context.Context, r auth.TokenRequest) (auth.AccessToken, error) {
	p.calls.Add(1)
	return p.TokenProvider.GetToken(ctx, r)
}

func TestWire_INGEST19_EmptySourceIsRejectedAsABadRequest(t *testing.T) {
	m, _ := loadWire(t)
	empty := filepath.Join(t.TempDir(), "empty.csv")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	kinds := map[string]func(source.SourceOptions) source.IngestionSource{
		"bytes": func(o source.SourceOptions) source.IngestionSource {
			return source.NewStreamSource(strings.NewReader(""), source.IngestionFormatCSV, o)
		},
		"file": func(o source.SourceOptions) source.IngestionSource {
			return source.NewFileSource(empty, source.IngestionFormatCSV, o)
		},
		"stream": func(o source.SourceOptions) source.IngestionSource {
			return source.NewStreamSource(readerFunc(func([]byte) (int, error) { return 0, io.EOF }), source.IngestionFormatCSV, o)
		},
	}
	// None: the client compresses (the default); a gzip of nothing is not empty, so judging after compression would send it.
	for kind, mk := range kinds {
		for _, comp := range []source.IngestionCompression{source.CompressionNone, source.CompressionGZip} {
			t.Run(kind+"_"+string(comp), func(t *testing.T) {
				s := newScriptedServer(t)
				tokens := &tokenCountingProvider{TokenProvider: auth.NewStaticTokenProvider("tok")}
				c := s.client(t, WithTokenProvider(tokens))
				_, err := c.IngestStream(context.Background(), "db", m.Tables.OK, mk(source.SourceOptions{Compression: comp}), IngestOptions{})
				var ie *IngestError
				if !errors.As(err, &ie) || !refused(ie) {
					t.Fatalf("err = %v, want a refusal", err)
				}
				if ie.Message != "Ingest rejected: data payload is empty" {
					t.Fatalf("message = %q", ie.Message)
				}
				if n := len(s.requests()); n != 0 {
					t.Fatalf("requests = %d, want 0", n)
				}
				if n := tokens.calls.Load(); n != 0 {
					t.Fatalf("token requests = %d, want 0", n)
				}
				// The next call on the same client works.
				if _, err := c.IngestStream(context.Background(), "db", m.Tables.OK, csvStream("a,b\n1,2\n"), IngestOptions{}); err != nil {
					t.Fatalf("next call: %v", err)
				}
				if n, k := len(s.requests()), tokens.calls.Load(); n != 1 || k != 1 {
					t.Fatalf("after the next call: requests = %d, tokens = %d, want 1 and 1", n, k)
				}
			})
		}
	}
}

func TestWire_INGEST19_ASourceOfOneByteIsNotEmpty(t *testing.T) {
	m, _ := loadWire(t)
	for _, comp := range []source.IngestionCompression{source.CompressionNone, source.CompressionGZip} {
		t.Run(string(comp), func(t *testing.T) {
			s := newScriptedServer(t)
			if _, err := s.client(t).IngestStream(context.Background(), "db", m.Tables.OK,
				source.NewStreamSource(strings.NewReader("x"), source.IngestionFormatCSV, source.SourceOptions{Compression: comp}), IngestOptions{}); err != nil {
				t.Fatalf("err = %v, want success", err)
			}
			if n := len(s.requests()); n != 1 {
				t.Fatalf("requests = %d, want 1", n)
			}
		})
	}
}

// INGEST-21: the caller's token provider fails: its own error comes back (not an IngestError), no
// request is sent.
var errProvider = errors.New("provider: vault unreachable")

func TestWire_INGEST21_TokenProviderFailurePassesThrough(t *testing.T) {
	s := newScriptedServer(t)
	c := s.client(t, WithTokenProvider(failingProvider{err: errProvider}))
	_, err := c.IngestStream(context.Background(), "db", "t", csvStream("a,b\n1,2\n"), IngestOptions{})
	var ie *IngestError
	if !errors.Is(err, errProvider) || errors.As(err, &ie) {
		t.Fatalf("err = %v, want the provider's error reachable and no *IngestError", err)
	}
	if n := len(s.requests()); n != 0 {
		t.Fatalf("requests = %d, want 0", n)
	}
}

// INGEST-23: the source id is a typed UUID, so its string cases do not apply; it is sent as id in lowercase, and the
// request id on the wire is <prefix>;<fresh uuid>, never the source id: two calls with one source id send two.
func TestWire_INGEST23_RequestIDIsFreshPerRequest(t *testing.T) {
	m, _ := loadWire(t)
	s := newScriptedServer(t)
	id := uuid.MustParse("0D6F7B3C-5E1A-4C2B-9F00-1A2B3C4D5E6F")
	for range 2 {
		src := source.NewStreamSource(strings.NewReader("a\n"), source.IngestionFormatCSV, source.SourceOptions{SourceID: id})
		res, err := s.client(t).IngestStream(context.Background(), "db", m.Tables.OK, src, IngestOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if res.SourceID != id || res.RequestID != s.requests()[len(s.requests())-1].requestID {
			t.Fatalf("result %+v does not name what was sent", res)
		}
	}
	r := s.requests()
	for _, rec := range r {
		tail, ok := strings.CutPrefix(rec.requestID, m.Policy.RequestIDPrefixes["go"]+";")
		if got, err := uuid.Parse(tail); !ok || err != nil || got == id {
			t.Fatalf("request id %q, want %s;<fresh uuid>", rec.requestID, m.Policy.RequestIDPrefixes["go"])
		}
		if rec.id != "0d6f7b3c-5e1a-4c2b-9f00-1a2b3c4d5e6f" {
			t.Fatalf("properties.id = %q, want the source id in lowercase", rec.id)
		}
	}
	if r[0].requestID == r[1].requestID {
		t.Fatal("two calls sent one request id")
	}
}

// INGEST-24 is N/A (the source is a closed Go type); a nil source must still not panic.
func TestWire_INGEST24_NilSourceIsABadRequest(t *testing.T) {
	s := newScriptedServer(t)
	_, err := s.client(t).IngestStream(context.Background(), "db", "t", nil, IngestOptions{})
	var ie *IngestError
	if !errors.As(err, &ie) || !refused(ie) || !strings.HasPrefix(ie.Message, "Ingest rejected: ") {
		t.Fatalf("err = %v, want a refusal", err)
	}
	if len(s.requests()) != 0 {
		t.Fatalf("want no request")
	}
}

// DB-5, DB-6, DB-14: an ingest names its database and table; a blank one is refused before the source is read.
func TestDB5And6And14_AnIngestNamesItsDatabaseAndTable(t *testing.T) {
	m, dir := loadTracking(t)
	var fx struct {
		Cases []struct {
			Name     string          `json:"name"`
			Kind     string          `json:"kind"`
			Database *string         `json:"database"`
			Table    json.RawMessage `json:"table"` // absent: T; null: none
			Expect   struct {
				Db      string `json:"db"`
				Refused bool   `json:"refused"`
			} `json:"expect"`
		} `json:"cases"`
	}
	readJSON(t, filepath.Join(dir, m.Database.Fixtures.Calls), &fx)
	for _, tc := range fx.Cases {
		if tc.Kind != "ingest" {
			continue
		}
		t.Run(tc.Name, func(t *testing.T) {
			database, table := "", "T"
			if tc.Database != nil {
				database = *tc.Database
			}
			if len(tc.Table) > 0 {
				table = ""
				_ = json.Unmarshal(tc.Table, &table)
			}
			s := newScriptedServer(t)
			tokens := &tokenCountingProvider{TokenProvider: auth.NewStaticTokenProvider("tok")}
			c := s.client(t, WithTokenProvider(tokens))
			payload := &countingReader{r: strings.NewReader("a,b\n1,2\n")}
			src := source.NewStreamSource(payload, source.IngestionFormatCSV, source.SourceOptions{})

			res, err := c.IngestStream(context.Background(), database, table, src, IngestOptions{})

			if tc.Expect.Refused {
				var ie *IngestError
				if !errors.As(err, &ie) || !refused(ie) {
					t.Fatalf("err = %v, want a refusal", err)
				}
				if len(s.requests()) != 0 || tokens.calls.Load() != 0 || payload.n != 0 {
					t.Fatalf("%d requests, %d token calls, %d bytes read, want none", len(s.requests()), tokens.calls.Load(), payload.n)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := s.requests()[0].database; got != tc.Expect.Db {
				t.Fatalf("properties.database = %q, want %q", got, tc.Expect.Db)
			}
			if res.Database != tc.Expect.Db || res.Table != table {
				t.Fatalf("result names %q.%q, want %q.%q", res.Database, res.Table, tc.Expect.Db, table)
			}
		})
	}
}

// DB-5 for a file: IngestFile sends its database and table the way IngestStream does.
func TestDB5_IngestFileSendsItsDatabaseAndTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rows.csv")
	if err := os.WriteFile(path, []byte("a,b\n1,2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := newScriptedServer(t)

	res, err := s.client(t).IngestFile(context.Background(), " tenant_a ", "Events", path, source.IngestionFormatCSV,
		IngestOptions{})

	if err != nil {
		t.Fatal(err)
	}
	if rec := s.requests()[0]; rec.database != "tenant_a" || rec.table != "Events" {
		t.Fatalf("sent to %q.%q, want tenant_a.Events", rec.database, rec.table)
	}
	if res.Database != "tenant_a" || res.Table != "Events" {
		t.Fatalf("result names %q.%q, want tenant_a.Events", res.Database, res.Table)
	}
}

// A blank name is refused before anything else: it wins over a closed client.
func TestABlankNameWinsOverAClosedClient(t *testing.T) {
	c := newScriptedServer(t).client(t)
	_ = c.Close()
	ctx := context.Background()

	_, ingestErr := c.IngestStream(ctx, " ", "T", csvStream("a\n"), IngestOptions{})
	_, lookupErr := c.QueryIngestionStatus(ctx, IngestionStatusFilter{Database: "db", Table: ""}, 0)

	for _, err := range []error{ingestErr, lookupErr} {
		var ie *IngestError
		if !errors.As(err, &ie) || !refused(ie) || errors.Is(err, ErrClosed) {
			t.Errorf("err = %v, want a blank-name refusal, not ErrClosed", err)
		}
	}
}
