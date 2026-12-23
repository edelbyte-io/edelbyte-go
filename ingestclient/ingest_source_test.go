package ingestclient

// Cancellation, bound and ownership of the source on the ingest path.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/ingest/source"
)

// ---------------------------------------------------------------- cancellation while reading the source

func TestSource_ReadErrorAfterCancelKeepsContextError(t *testing.T) {
	cause := errors.New("stop reason")
	for name, mk := range map[string]func() (context.Context, context.CancelFunc, error){
		"cancel": func() (context.Context, context.CancelFunc, error) {
			c, f := context.WithCancel(context.Background())
			return c, f, context.Canceled
		},
		"cause": func() (context.Context, context.CancelFunc, error) {
			c, f := context.WithCancelCause(context.Background())
			return c, func() { f(cause) }, cause
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newScriptedServer(t)
			ctx, cancel, want := mk()
			src := source.NewStreamSource(readerFunc(func([]byte) (int, error) {
				cancel()
				return 0, io.ErrUnexpectedEOF
			}), source.IngestionFormatCSV, source.SourceOptions{})
			_, err := s.client(t).IngestStream(ctx, "db", "T", src, IngestOptions{})
			if !errors.Is(err, want) || !errors.Is(err, ctx.Err()) {
				t.Fatalf("err = %v, want errors.Is the context error and cause", err)
			}
			if n := len(s.requests()); n != 0 {
				t.Fatalf("requests = %d", n)
			}
		})
	}
}

type countingSource struct {
	source.IngestionSource
	datas atomic.Int32
}

func (c *countingSource) Data() (io.ReadCloser, error) {
	c.datas.Add(1)
	return c.IngestionSource.Data()
}

func TestSource_CancelledContextIsRejectedBeforeTheSourceIsOpened(t *testing.T) {
	s := newScriptedServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	src := &countingSource{IngestionSource: csvStream("a,b\n")}
	_, err := s.client(t).IngestStream(ctx, "db", "T", src, IngestOptions{})
	var ie *IngestError
	if !errors.Is(err, context.Canceled) || errors.As(err, &ie) {
		t.Fatalf("err = %v, want context.Canceled, not an IngestError", err)
	}
	if src.datas.Load() != 0 || len(s.requests()) != 0 {
		t.Fatalf("source opened %d times, requests %d, want 0 and 0", src.datas.Load(), len(s.requests()))
	}
}

// readCap is how many reads the endless source serves before it fails: a read path that ignores
// cancellation ends in this error, never in a hang.
const readCap = 5000

// endless yields data until readCap reads, then io.ErrUnexpectedEOF; after is called on the n-th read.
func endless(reads *atomic.Int32, after func(n int)) io.Reader {
	return readerFunc(func(p []byte) (int, error) {
		n := int(reads.Add(1))
		if n > readCap {
			return 0, io.ErrUnexpectedEOF
		}
		if after != nil {
			after(n)
		}
		return copy(p, bytes.Repeat([]byte("a,b\n"), 256)), nil
	})
}

// bounded runs f and fails the test, rather than hanging it, when f does not return in time.
func bounded(t *testing.T, f func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the call did not return within 10 s")
		return nil
	}
}

func TestSource_CancelDuringReadIsHonouredBetweenChunks(t *testing.T) {
	s := newScriptedServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	var reads atomic.Int32
	src := source.NewStreamSource(endless(&reads, func(n int) {
		if n == 3 {
			cancel()
		}
	}), source.IngestionFormatCSV, source.SourceOptions{})
	err := bounded(t, func() error { return errOf(s.client(t).IngestStream(ctx, "db", "T", src, IngestOptions{})) })
	var ie *IngestError
	if !errors.Is(err, context.Canceled) || errors.As(err, &ie) {
		t.Fatalf("err = %v, want context.Canceled, not an IngestError", err)
	}
	if n := reads.Load(); n > 4 || len(s.requests()) != 0 {
		t.Fatalf("reads = %d, requests = %d, want the copy to stop at once", n, len(s.requests()))
	}
}

func TestSource_CallerDeadlineDuringReadIsDeadlineExceeded(t *testing.T) {
	s := newScriptedServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	var reads atomic.Int32
	src := source.NewStreamSource(endless(&reads, func(int) { time.Sleep(time.Millisecond) }), source.IngestionFormatCSV, source.SourceOptions{})
	err := bounded(t, func() error { return errOf(s.client(t).IngestStream(ctx, "db", "T", src, IngestOptions{})) })
	var ie *IngestError
	if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ie) {
		t.Fatalf("err = %v, want DeadlineExceeded, not an IngestError", err)
	}
	if n := reads.Load(); n > readCap/2 {
		t.Fatalf("reads = %d, want the copy to stop soon after the deadline", n)
	}
}

func TestSource_CloseDuringReadIsErrClosed(t *testing.T) {
	s := newScriptedServer(t)
	c := s.client(t)
	var reads atomic.Int32
	src := source.NewStreamSource(endless(&reads, func(n int) {
		if n == 3 {
			_ = c.Close()
		}
	}), source.IngestionFormatCSV, source.SourceOptions{})
	err := bounded(t, func() error { return errOf(c.IngestStream(context.Background(), "db", "T", src, IngestOptions{})) })
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	// Close reaches the call's context asynchronously: more reads may happen on a loaded runner, never
	// the whole cap (the same bound as the deadline test).
	if n := reads.Load(); n > readCap/2 || len(s.requests()) != 0 {
		t.Fatalf("reads = %d, requests = %d, want the copy to stop at once", n, len(s.requests()))
	}
}

// ---------------------------------------------------------------- closing the source

type closeCountingSource struct {
	source.IngestionSource
	dataCloses atomic.Int32
	srcCloses  atomic.Int32
}

type countedRC struct {
	io.Reader
	n *atomic.Int32
}

func (c countedRC) Close() error { c.n.Add(1); return nil }

func (c *closeCountingSource) Data() (io.ReadCloser, error) {
	rc, err := c.IngestionSource.Data()
	if err != nil {
		return nil, err
	}
	return countedRC{Reader: rc, n: &c.dataCloses}, nil
}

func (c *closeCountingSource) Close() error { c.srcCloses.Add(1); return nil }

func TestSource_ExactlyOneCloseOnEveryPath(t *testing.T) {
	cases := map[string]struct {
		r       io.Reader
		wantErr bool
		timeout time.Duration
	}{
		"success":    {r: strings.NewReader("a,b\n1,2\n")},
		"empty":      {r: strings.NewReader(""), wantErr: true},
		"read error": {r: io.MultiReader(strings.NewReader("a,b\n"), readerFunc(func([]byte) (int, error) { return 0, io.ErrUnexpectedEOF })), wantErr: true},
		"unreadable": {r: readerFunc(func([]byte) (int, error) { return 0, errors.New("boom") }), wantErr: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			s := newScriptedServer(t)
			opts := []ClientOption{}
			if tc.timeout > 0 {
				opts = append(opts, WithIngestTimeout(tc.timeout))
			}
			spy := &closeSpy{Reader: tc.r}
			src := &closeCountingSource{IngestionSource: source.NewStreamSource(spy, source.IngestionFormatAvro, source.SourceOptions{})}
			_, err := s.client(t, opts...).IngestStream(context.Background(), "db", "T", src, IngestOptions{})
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if got := src.dataCloses.Load(); got != 1 {
				t.Fatalf("Data() reader closed %d times, want 1", got)
			}
			if spy.closed || src.srcCloses.Load() != 0 {
				t.Fatalf("the caller's stream/source was closed (stream %v, source %d)", spy.closed, src.srcCloses.Load())
			}
		})
	}
}

// ---------------------------------------------------------------- a source of the caller's own

// minimalSource implements only what IngestionSource requires.
type minimalSource struct{ format source.IngestionFormat }

func (s minimalSource) Format() source.IngestionFormat { return s.format }
func (s minimalSource) SourceID() uuid.UUID            { return uuid.Nil }
func (s minimalSource) Data() (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("a,b\n")), nil
}

// declaringSource also declares the compression its payload carries.
type declaringSource struct {
	minimalSource
	declared source.IngestionCompression
}

func (s declaringSource) DeclaredCompression() source.IngestionCompression { return s.declared }

// The client derives the compression from the format, or from DeclaredCompression when present.
func TestSource_OwnSourceCompression(t *testing.T) {
	cases := map[string]struct {
		src  source.IngestionSource
		want string
	}{
		"text is gzipped":          {minimalSource{source.IngestionFormatCSV}, "gzip"},
		"avro is sent unchanged":   {minimalSource{source.IngestionFormatAvro}, ""},
		"declared none is gzipped": {declaringSource{minimalSource{source.IngestionFormatCSV}, source.CompressionNone}, "gzip"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			var props struct {
				Compression string `json:"compression"`
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := r.ParseMultipartForm(1 << 20); err != nil {
					t.Errorf("ParseMultipartForm: %v", err)
				}
				_ = json.Unmarshal([]byte(r.FormValue("properties")), &props)
			}))
			defer srv.Close()

			ic, err := NewDirectIngestClient(srv.URL)
			if err != nil {
				t.Fatalf("NewDirectIngestClient: %v", err)
			}
			if _, err := ic.IngestStream(context.Background(), "db", "t", c.src, IngestOptions{}); err != nil {
				t.Fatalf("IngestStream: %v", err)
			}
			if props.Compression != c.want {
				t.Errorf("compression = %q, want %q", props.Compression, c.want)
			}
		})
	}
}
