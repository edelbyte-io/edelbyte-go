package ingestclient

// ERR-11 and ERR-12 (manifest.concurrency): the Retry-After delay of a 429 or 503 answer to an
// ingest or a status lookup, and how much of a very large error body is read.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

type retryAfterCase struct {
	Name       string          `json:"name"`
	Status     int             `json:"status"`
	RetryAfter json.RawMessage `json:"retryAfter"`
	Expect     struct {
		Seconds   int  `json:"seconds"`
		Tolerance int  `json:"toleranceSeconds"`
		Absent    bool `json:"absent"`
	} `json:"expect"`
}

// header renders the case's Retry-After value: a string as given, an HTTP date n seconds from now, or none.
func (c retryAfterCase) header() string {
	var value string
	if json.Unmarshal(c.RetryAfter, &value) == nil { // a string, or null for no header
		return value
	}
	var offset struct {
		Seconds int `json:"dateOffsetSeconds"`
	}
	_ = json.Unmarshal(c.RetryAfter, &offset)
	return time.Now().Add(time.Duration(offset.Seconds) * time.Second).UTC().Format(http.TimeFormat)
}

type concurrencyManifest struct {
	Gzip struct {
		XFL byte `json:"xfl"`
	} `json:"gzip"`
	Fixtures struct {
		RetryAfter string `json:"retryAfter"`
	} `json:"fixtures"`
	ErrorBody struct {
		SizeBytes    int64 `json:"sizeBytes"`
		MaxReadBytes int64 `json:"maxReadBytes"`
	} `json:"errorBody"`
}

func loadConcurrency(t *testing.T) (concurrencyManifest, string) {
	t.Helper()
	dir := findConformanceDir(t)
	var m struct {
		Concurrency concurrencyManifest `json:"concurrency"`
	}
	if err := json.Unmarshal(fixtureBytes(t, dir, "manifest.json"), &m); err != nil {
		t.Fatal(err)
	}
	return m.Concurrency, dir
}

// askedDelay is the delay an error carries, through the one-method interface a caller asserts.
func askedDelay(t *testing.T, err error) (time.Duration, bool) {
	t.Helper()
	var ra interface{ RetryAfter() (time.Duration, bool) }
	if !errors.As(err, &ra) {
		t.Fatalf("err = %T %v, want an error with RetryAfter()", err, err)
	}
	return ra.RetryAfter()
}

func callsOf() map[string]func(c *DirectIngestClient) error {
	ctx := context.Background()
	return map[string]func(c *DirectIngestClient) error{
		"ingest": func(c *DirectIngestClient) error {
			_, err := c.IngestStream(ctx, "db", "t", csvStream("a,b\n1,2\n"), IngestOptions{})
			return err
		},
		"lookup": func(c *DirectIngestClient) error {
			_, err := c.QueryIngestionStatus(ctx, IngestionStatusFilter{Database: "db", Table: "t", IDs: []uuid.UUID{uuid.New()}}, 0)
			return err
		},
	}
}

func TestERR11_RetryAfterOfAnErrorAnswer(t *testing.T) {
	m, dir := loadConcurrency(t)
	var fx struct {
		Cases []retryAfterCase `json:"cases"`
	}
	if err := json.Unmarshal(fixtureBytes(t, dir, m.Fixtures.RetryAfter), &fx); err != nil {
		t.Fatal(err)
	}

	// A gateway answers a 429 or 503 in JSON or in plain text: the ingest error is built from either.
	bodies := map[string]struct{ contentType, text string }{
		"json": {"application/json", `{"error":{"code":"Busy","message":"try later"}}`},
		"text": {"text/plain", "slow down"},
	}
	type variant struct {
		name        string
		call        func(c *DirectIngestClient) error
		contentType string
		text        string
	}
	var variants []variant
	for name, call := range callsOf() {
		for kind, body := range bodies {
			variants = append(variants, variant{name + "/" + kind, call, body.contentType, body.text})
		}
	}

	for _, tc := range fx.Cases {
		for _, v := range variants {
			t.Run(tc.Name+"/"+v.name, func(t *testing.T) {
				var hits atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					hits.Add(1)
					if h := tc.header(); h != "" {
						w.Header().Set("Retry-After", h)
					}
					w.Header().Set("Content-Type", v.contentType)
					w.WriteHeader(tc.Status)
					_, _ = w.Write([]byte(v.text))
				}))
				defer srv.Close()

				c, err := NewDirectIngestClient(srv.URL, WithToken("t"), WithRetryPolicy(NoRetry()), WithLogger(slog.New(slog.DiscardHandler)))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = c.Close() }()

				err = v.call(c)
				var ie *IngestError
				if !errors.As(err, &ie) || ie.StatusCode != tc.Status {
					t.Fatalf("err = %v, want an IngestError with status %d", err, tc.Status)
				}
				got, ok := askedDelay(t, err)
				if ok == tc.Expect.Absent {
					t.Errorf("RetryAfter given = %v, want %v", ok, !tc.Expect.Absent)
				}
				if ok {
					want := time.Duration(tc.Expect.Seconds) * time.Second
					tolerance := time.Duration(tc.Expect.Tolerance) * time.Second
					if got < want-tolerance || got > want+tolerance {
						t.Errorf("RetryAfter = %v, want %v ± %v", got, want, tolerance)
					}
				}
				if n := hits.Load(); n != 1 {
					t.Errorf("requests = %d, want 1 (no retry)", n)
				}
			})
		}
	}
}

// A very large error body is read up to the bound and no further; the message is as for a small body.
func TestERR12_AHugeErrorBodyIsReadUpToTheBound(t *testing.T) {
	m, _ := loadConcurrency(t)

	for name, call := range callsOf() {
		t.Run(name, func(t *testing.T) {
			var written atomic.Int64
			done := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				defer close(done)
				w.Header().Set("Content-Length", fmt.Sprint(m.ErrorBody.SizeBytes))
				w.WriteHeader(http.StatusBadGateway)
				chunk := []byte(strings.Repeat("x", 64<<10))
				for written.Load() < m.ErrorBody.SizeBytes {
					n, err := w.Write(chunk)
					written.Add(int64(n))
					if err != nil {
						return
					}
				}
			}))
			defer srv.Close()

			c, err := NewDirectIngestClient(srv.URL, WithToken("t"), WithRetryPolicy(NoRetry()), WithLogger(slog.New(slog.DiscardHandler)))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()

			err = call(c)
			var ie *IngestError
			if !errors.As(err, &ie) || ie.StatusCode != http.StatusBadGateway ||
				!strings.Contains(ie.Message, strings.Repeat("x", maxErrorChars)+"… (") {
				t.Fatalf("err = %v, want the 502 quoted as for a small body", err)
			}
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("the server is still writing: the client did not stop reading")
			}
			if got := written.Load(); got >= m.ErrorBody.SizeBytes {
				t.Errorf("the server wrote all %d bytes: the client read the whole body (bound %d)", got, m.ErrorBody.MaxReadBytes)
			}
		})
	}
}
