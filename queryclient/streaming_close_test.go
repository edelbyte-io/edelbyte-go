package queryclient

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// A row read cut by the result's own Close, from another goroutine, fails with ErrClosed.
func TestStreamingNextRowAfterResultCloseIsErrClosed(t *testing.T) {
	pr, pw := io.Pipe()
	go func() {
		_, _ = io.WriteString(pw, `[{"FrameType":"DataSetHeader","Version":"v2.0"},`+
			`{"FrameType":"DataTable","TableId":0,"TableKind":"PrimaryResult","TableName":"PrimaryResult",`+
			`"Columns":[{"ColumnName":"x","ColumnType":"int"}],"Rows":[[1],`)
		// The rest of the response never comes: the next read blocks until Close.
	}()
	res := newStreamingQueryResult(context.Background(), slog.New(slog.DiscardHandler), pr, nil, "EBGO.query;r1")
	tbl, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("NextTable = %v, %v", ok, err)
	}
	if _, ok, err := tbl.NextRow(); err != nil || !ok {
		t.Fatalf("first NextRow = %v, %v", ok, err)
	}

	done := make(chan error, 1)
	go func() {
		_, _, err := tbl.NextRow()
		done <- err
	}()
	time.Sleep(20 * time.Millisecond) // let NextRow block on the read
	if err := res.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("NextRow did not return after Close")
	}
	var qe *QueryError
	if !errors.Is(err, ErrClosed) || !errors.As(err, &qe) || qe.RequestID != "EBGO.query;r1" {
		t.Fatalf("err = %v, want a *QueryError carrying the request id with ErrClosed as its cause", err)
	}
	// Once the stream is closed, a further read fails the same way.
	if _, _, err := tbl.NextRow(); !errors.Is(err, ErrClosed) {
		t.Fatalf("NextRow after the failure = %v, want ErrClosed", err)
	}
}

// A row already buffered is not handed out after Close.
func TestStreamingBufferedRowAfterCloseIsErrClosed(t *testing.T) {
	body := `[{"FrameType":"DataSetHeader","Version":"v2.0"},` +
		`{"FrameType":"DataTable","TableId":0,"TableKind":"PrimaryResult","TableName":"PrimaryResult",` +
		`"Columns":[{"ColumnName":"x","ColumnType":"int"}],"Rows":[[1],[2]]},` +
		`{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}]`
	res := newStreamingQueryResult(context.Background(), slog.New(slog.DiscardHandler), io.NopCloser(strings.NewReader(body)), nil, "r1")
	tbl, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("NextTable = %v, %v", ok, err)
	}

	if err := res.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if row, ok, err := tbl.NextRow(); !errors.Is(err, ErrClosed) || ok || row != nil {
		t.Fatalf("NextRow after Close = %v, %v, %v; want ErrClosed and no row", row, ok, err)
	}
}

// Close after a table was read to its end is a no-op for that table (STREAM-4).
func TestStreamingExhaustedTableAfterCloseIsClean(t *testing.T) {
	body := `[{"FrameType":"DataSetHeader","Version":"v2.0"},` +
		`{"FrameType":"DataTable","TableId":0,"TableKind":"PrimaryResult","TableName":"PrimaryResult",` +
		`"Columns":[{"ColumnName":"x","ColumnType":"int"}],"Rows":[[1]]},` +
		`{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}]`
	res := newStreamingQueryResult(context.Background(), slog.New(slog.DiscardHandler), io.NopCloser(strings.NewReader(body)), nil, "r1")
	tbl, _, _ := res.NextTable()
	if _, err := tbl.NextRows(10); err != nil {
		t.Fatalf("NextRows: %v", err)
	}

	_ = res.Close()
	if row, ok, err := tbl.NextRow(); err != nil || ok || row != nil {
		t.Fatalf("NextRow on an exhausted table after Close = %v, %v, %v; want a clean end", row, ok, err)
	}
}

// Close from another goroutine while NextTable reads is race-free and cuts the read.
func TestStreamingCloseDuringNextTable(t *testing.T) {
	pr, pw := io.Pipe()
	go func() {
		_, _ = io.WriteString(pw, `[{"FrameType":"DataSetHeader","Version":"v2.0"},{"FrameType":"Data`)
		// The rest of the frame never comes: NextTable blocks until Close.
	}()
	res := newStreamingQueryResult(context.Background(), slog.New(slog.DiscardHandler), pr, nil, "r1")

	done := make(chan error, 1)
	go func() {
		_, _, err := res.NextTable()
		done <- err
	}()
	time.Sleep(20 * time.Millisecond) // let NextTable block on the read
	_ = res.Close()

	select {
	case err := <-done:
		// nil when Close won before the read started; ErrClosed when it cut the read.
		if err != nil && !errors.Is(err, ErrClosed) {
			t.Fatalf("NextTable = %v, want ErrClosed or a clean end", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("NextTable did not return after Close")
	}
}

// blockingBody serves its prefix, then blocks every further Read until Close, and says when it first has nothing left
// to serve, so a test knows the reader is parked without sleeping.
type blockingBody struct {
	prefix    *strings.Reader
	blocked   chan struct{}
	closed    chan struct{}
	blockOnce sync.Once
	closeOnce sync.Once
}

func newBlockingBody(prefix string) *blockingBody {
	return &blockingBody{prefix: strings.NewReader(prefix), blocked: make(chan struct{}), closed: make(chan struct{})}
}

func (b *blockingBody) Read(p []byte) (int, error) {
	if n, _ := b.prefix.Read(p); n > 0 {
		return n, nil
	}
	b.blockOnce.Do(func() { close(b.blocked) })
	<-b.closed
	return 0, io.ErrClosedPipe
}

func (b *blockingBody) Close() error {
	b.closeOnce.Do(func() { close(b.closed) })
	return nil
}

// STREAM-12 and STREAM-4: the read that reaches the end of a table's rows reads the frame after it; a Close from
// another goroutine while that read is parked fails it with ErrClosed, race-free, and leaves the result finished.
func TestStreamingCloseDuringReadAhead(t *testing.T) {
	body := newBlockingBody(`[{"FrameType":"DataSetHeader","Version":"v2.0"},` +
		`{"FrameType":"DataTable","TableId":0,"TableKind":"PrimaryResult","TableName":"PrimaryResult",` +
		`"Columns":[{"ColumnName":"x","ColumnType":"int"}],"Rows":[[1],[2]]}`)
	res := newStreamingQueryResult(context.Background(), slog.New(slog.DiscardHandler), body, nil, "EBGO.query;r1")
	tbl, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("NextTable = %v, %v", ok, err)
	}
	for i := 0; i < 2; i++ {
		if _, ok, err := tbl.NextRow(); err != nil || !ok {
			t.Fatalf("NextRow %d = %v, %v", i, ok, err)
		}
	}

	done := make(chan error, 1)
	go func() {
		_, _, err := tbl.NextRow() // the end of the rows: reads ahead, and parks on the body
		done <- err
	}()
	select {
	case <-body.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the read of the end of the rows never reached the body")
	}
	if err := res.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("NextRow did not return after Close")
	}
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	if _, ok, err := tbl.NextRow(); err != nil || ok {
		t.Fatalf("NextRow after the failure = %v, %v; want no more rows and no error", ok, err)
	}
	if _, ok, err := res.NextTable(); err != nil || ok {
		t.Fatalf("NextTable after the failure = %v, %v; want (false, nil)", ok, err)
	}
}
