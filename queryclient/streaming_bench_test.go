package queryclient

// Streaming throughput/allocation baseline, swept by row count.
//
// Fixture is generated once per row count, before b.ResetTimer(), then served statically
// inside the loop. Why: Go's alloc counters are process-wide, not per-goroutine — generating
// the stream inside b.N would count the producer's allocations as the consumer's.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"
)

// staticBodyTransport replays a fixed body per request (bench equivalent of staticRoundTripper).
type staticBodyTransport struct{ body []byte }

func (s *staticBodyTransport) RoundTrip(_ *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(s.body)),
	}, nil
}

func BenchmarkStreamRows(b *testing.B) {
	for _, n := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			pr, pw := io.Pipe()
			var written int64
			go writeLargeFrameStream(pw, n, &written)
			body, err := io.ReadAll(pr)
			if err != nil {
				b.Fatalf("generate fixture: %v", err)
			}
			query := fmt.Sprintf("BigTable | take %d", n)

			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				c, err := New(
					"http://localhost:8080",
					WithHTTPClient(&http.Client{Transport: &staticBodyTransport{body: body}}),
				)
				if err != nil {
					b.Fatalf("New: %v", err)
				}

				res, err := c.ExecuteQueryStreaming(context.Background(), "Samples", query, nil)
				if err != nil {
					b.Fatalf("ExecuteQueryStreaming: %v", err)
				}
				tbl, ok, err := res.NextTable()
				if err != nil || !ok {
					b.Fatalf("NextTable: ok=%v err=%v", ok, err)
				}
				count := 0
				for {
					_, ok, err := tbl.NextRow()
					if err != nil {
						b.Fatalf("NextRow: %v", err)
					}
					if !ok {
						break
					}
					count++
				}
				if count != n {
					b.Fatalf("streamed %d rows, want %d", count, n)
				}
				if err := res.Close(); err != nil {
					b.Fatalf("Close: %v", err)
				}
			}
		})
	}
}
