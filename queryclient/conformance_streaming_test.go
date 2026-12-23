package queryclient

// Conformance tests for streaming query results (STREAM-1..8). Driven by
// TestStreamingScenarios off manifest.streaming.scenarios. Fixture-based cases (STREAM-2/5/6/8)
// mock the transport with a committed fixture; large-result cases (STREAM-1/3/4) generate the
// 1,000,000-row frame stream lazily via an io.Pipe, so laziness and cancellation are observable
// without materializing ~36 MB.

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// streamingManifest reads manifest.streaming (mirrors parityManifest's pattern).
type streamingManifest struct {
	Streaming struct {
		Scenarios []streamScenarioEntry `json:"scenarios"`
	} `json:"streaming"`
	// Query holds only the one block STREAM-8 needs; parityManifest owns the rest.
	Query map[string]struct {
		StreamingParseError *struct {
			Raises          bool   `json:"raises"`
			MessageIncludes string `json:"messageIncludes"`
		} `json:"streamingParseError"`
	} `json:"query"`
}

type streamScenarioEntry struct {
	ID                    string  `json:"id"`
	Fixture               *string `json:"fixture"`
	RequiresTransportHook bool    `json:"requiresTransportHook"`
	EngineBlocked         bool    `json:"engineBlocked"`
	Note                  *string `json:"note"`
}

func loadStreamingManifest(t *testing.T, conformanceDir string) streamingManifest {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(conformanceDir, "manifest.json"))
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	var m streamingManifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	return m
}

func newStreamClient(t *testing.T, tr http.RoundTripper) *V2QueryClient {
	t.Helper()
	c, err := New("http://localhost:8080", WithHTTPClient(&http.Client{Transport: tr}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// drainRows reads every row of the current table and returns the count.
func drainRows(t *testing.T, tbl *StreamingTable) int {
	t.Helper()
	n := 0
	for {
		_, ok, err := tbl.NextRow()
		if err != nil {
			t.Fatalf("NextRow: %v", err)
		}
		if !ok {
			return n
		}
		n++
	}
}

// TestStreamingScenarios runs every manifest.streaming.scenarios entry. EngineBlocked
// scenarios skip; the rest dispatch by id in the switch below — an unhandled id fails loudly,
// so no separate coverage-check test is needed.
func TestStreamingScenarios(t *testing.T) {
	dir := findConformanceDir(t)
	m := loadStreamingManifest(t, dir)
	// A missing/renamed manifest.streaming block must fail, not silently skip everything.
	if len(m.Streaming.Scenarios) == 0 {
		t.Fatal("manifest.streaming.scenarios is empty or unreadable — check conformance/manifest.json")
	}
	for _, scenario := range m.Streaming.Scenarios {
		if scenario.EngineBlocked {
			note := "engineBlocked, no note in manifest"
			if scenario.Note != nil {
				note = *scenario.Note
			}
			t.Run(scenario.ID, func(t *testing.T) { t.Skip(note) })
			continue
		}
		t.Run(scenario.ID, func(t *testing.T) {
			switch scenario.ID {
			case "STREAM-1", "STREAM-3":
				// STREAM-3 shares STREAM-1's fixture and assertion.
				assertStream1(t)
			case "STREAM-2":
				assertStream2(t)
			case "STREAM-4":
				assertStream4(t)
			case "STREAM-5":
				assertStream5(t)
			case "STREAM-6":
				assertStream6(t)
			case "STREAM-8":
				assertStream8(t, m)
			default:
				t.Fatalf("no assertion wired for %s — add one, or mark it requiresTransportHook/engineBlocked in conformance/manifest.json", scenario.ID)
			}
		})
	}
}

// STREAM-6: an empty result table yields zero rows without throwing.
func assertStream6(t *testing.T) {
	c := mockClient(t, loadQueryFixture(t, "v2_streaming_empty.json"))
	res, err := c.ExecuteQueryStreaming(context.Background(), "Samples", "EmptyTable | where 1 == 0", nil)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	defer func() { _ = res.Close() }()

	tbl, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("expected one table: ok=%v err=%v", ok, err)
	}
	if n := drainRows(t, tbl); n != 0 {
		t.Errorf("empty table rows = %d, want 0", n)
	}
	if _, ok, err := res.NextTable(); err != nil || ok {
		t.Fatalf("after the empty table: ok=%v err=%v, want (false, nil)", ok, err)
	}
	if res.Version() != "v2.0" {
		t.Errorf("version = %q, want v2.0", res.Version())
	}
}

// STREAM-2: a DataSetCompletion with HasErrors=true after some rows surfaces as a
// typed error; rows delivered before it remain valid.
func assertStream2(t *testing.T) {
	c := mockClient(t, loadQueryFixture(t, "v2_streaming_mid_error.json"))
	res, err := c.ExecuteQueryStreaming(context.Background(), "Samples", "FlakyTable", nil)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	defer func() { _ = res.Close() }()

	tbl, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("first table: ok=%v err=%v", ok, err)
	}
	var ids []int64
	// The read that reaches the end of the last table returns the completion error (STREAM-12), so reading
	// the rows to their end never takes a cut result for a complete one.
	var err2 error
	for {
		row, ok, err := tbl.NextRow()
		if err != nil {
			err2 = err
			break
		}
		if !ok {
			break
		}
		id, _ := row.GetLong("Id")
		ids = append(ids, deref(t, id))
	}
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Errorf("rows before error = %v, want [1 2]", ids)
	}
	if err2 == nil {
		t.Fatal("reading the last table to its end should return the completion error")
	}
	var qe *QueryError
	if !errors.As(err2, &qe) {
		t.Fatalf("err = %T, want *QueryError", err2)
	}
	if !strings.Contains(qe.Message, "downstream shard unavailable") {
		t.Errorf("error %q should carry the OneApiErrors message", qe.Message)
	}
	// Reported once: the result is complete afterwards.
	if _, ok, err := res.NextTable(); err != nil || ok {
		t.Fatalf("NextTable after the error = %v, %v; want (false, nil)", ok, err)
	}
	if !res.HasErrors() {
		t.Error("HasErrors() should be true after a partial-failure completion")
	}
}

// STREAM-5: multiple tables expose their schema (columns) in order before rows;
// advancing to the next table without reading all rows of the current one discards
// the remainder by skipping tokens (no materialization).
func assertStream5(t *testing.T) {
	c := mockClient(t, loadQueryFixture(t, "v2_primary_result.json"))
	res, err := c.ExecuteQueryStreaming(context.Background(), "Samples", "Events | take 2", nil)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	defer func() { _ = res.Close() }()

	t1, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("first table: ok=%v err=%v", ok, err)
	}
	if got := len(t1.ColumnNames()); got != 9 {
		t.Errorf("table 1 columns = %d, want 9 (schema before rows)", got)
	}

	// Advance WITHOUT reading table 1's rows: the remainder must be discarded.
	t2, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("second table: ok=%v err=%v", ok, err)
	}
	if got := len(t2.ColumnNames()); got != 3 {
		t.Errorf("table 2 columns = %d, want 3 (QueryCompletionInformation)", got)
	}

	if _, ok, err := res.NextTable(); err != nil || ok {
		t.Fatalf("after the last table: ok=%v err=%v, want (false, nil)", ok, err)
	}
}

// largeRowCount matches conformance manifest query.v2_streaming_large (1,000,000).
const largeRowCount = 1_000_000

// pipeStreamTransport serves a lazily generated v2 frame stream for a BigTable of
// `rows` rows (formula: row i -> [i, "row-i", i.5, i%2==0]). `written` counts rows
// produced; `done` closes when the producer goroutine returns (so cancellation can
// be asserted deterministically).
type pipeStreamTransport struct {
	rows    int
	written int64
	done    chan struct{}
}

func (p *pipeStreamTransport) RoundTrip(_ *http.Request) (*http.Response, error) {
	pr, pw := io.Pipe()
	go func() {
		defer close(p.done)
		writeLargeFrameStream(pw, p.rows, &p.written)
	}()
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       pr,
	}, nil
}

// writeLargeFrameStream emits [DataSetHeader, DataTable(Rows...), DataSetCompletion]
// to pw, incrementing *written per row. It stops early (returning) once the reader
// closes the pipe, which is how mid-stream cancellation aborts the transfer.
func writeLargeFrameStream(pw *io.PipeWriter, n int, written *int64) {
	bw := bufio.NewWriterSize(pw, 16*1024)
	fail := func(err error) { _ = pw.CloseWithError(err) }
	write := func(s string) bool {
		if _, err := bw.WriteString(s); err != nil {
			fail(err)
			return false
		}
		return true
	}
	if !write(`[{"FrameType":"DataSetHeader","IsProgressive":false,"Version":"v2.0"},`) {
		return
	}
	if !write(`{"FrameType":"DataTable","TableId":0,"TableKind":"PrimaryResult","TableName":"PrimaryResult",` +
		`"Columns":[{"ColumnName":"Id","ColumnType":"long"},{"ColumnName":"Name","ColumnType":"string"},` +
		`{"ColumnName":"Value","ColumnType":"real"},{"ColumnName":"Active","ColumnType":"bool"}],"Rows":[`) {
		return
	}
	for i := 0; i < n; i++ {
		active := "false"
		if i%2 == 0 {
			active = "true"
		}
		sep := ""
		if i > 0 {
			sep = ","
		}
		if !write(fmt.Sprintf(`%s[%d,"row-%d",%d.5,%s]`, sep, i, i, i, active)) {
			return
		}
		atomic.AddInt64(written, 1)
		if i%256 == 0 { // flush periodically so the reader gets bytes (and backpressure kicks in)
			if err := bw.Flush(); err != nil {
				fail(err)
				return
			}
		}
	}
	if !write(`]},{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}]`) {
		return
	}
	if err := bw.Flush(); err != nil {
		fail(err)
		return
	}
	_ = pw.Close()
}

// STREAM-1 + STREAM-3: stream a 1,000,000-row result row-by-row without
// materializing the table; the first row is observed long before the whole transfer
// is produced (time-to-first-row << time-to-last-byte), and first/last row values
// match the documented formula.
func assertStream1(t *testing.T) {
	n := largeRowCount
	if testing.Short() {
		n = 20_000
	}
	tr := &pipeStreamTransport{rows: n, done: make(chan struct{})}
	c := newStreamClient(t, tr)

	res, err := c.ExecuteQueryStreaming(context.Background(), "Samples", "BigTable | take 1000000", nil)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	defer func() { _ = res.Close() }()

	tbl, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("expected a table: ok=%v err=%v", ok, err)
	}

	first, ok, err := tbl.NextRow()
	if err != nil || !ok {
		t.Fatalf("first row: ok=%v err=%v", ok, err)
	}
	// STREAM-3: only a small prefix has been produced by the time the first
	// row is read, proving pull-based laziness rather than full buffering.
	if produced := atomic.LoadInt64(&tr.written); produced >= int64(n) {
		t.Errorf("first row read after %d/%d rows produced; expected lazy (far fewer)", produced, n)
	}
	if id, _ := first.GetLong("Id"); deref(t, id) != 0 {
		t.Errorf("first row Id = %d, want 0", *id)
	}
	if name, _ := first.GetString("Name"); deref(t, name) != "row-0" {
		t.Errorf("first row Name = %q, want row-0", *name)
	}
	if v, _ := first.GetDouble("Value"); deref(t, v) != 0.5 {
		t.Errorf("first row Value = %v, want 0.5", *v)
	}

	count := int64(1) // already read the first row
	var last Row
	for {
		row, ok, err := tbl.NextRow()
		if err != nil {
			t.Fatalf("NextRow at %d: %v", count, err)
		}
		if !ok {
			break
		}
		last = row
		count++
	}
	if count != int64(n) {
		t.Fatalf("streamed %d rows, want %d", count, n)
	}
	if id, _ := last.GetLong("Id"); deref(t, id) != int64(n-1) {
		t.Errorf("last row Id = %d, want %d", *id, n-1)
	}
	if name, _ := last.GetString("Name"); deref(t, name) != fmt.Sprintf("row-%d", n-1) {
		t.Errorf("last row Name = %q, want row-%d", *name, n-1)
	}
	if _, ok, err := res.NextTable(); err != nil || ok {
		t.Fatalf("after the table: ok=%v err=%v, want (false, nil)", ok, err)
	}
}

// STREAM-4: cancelling/closing mid-stream aborts the underlying transfer rather than
// draining it; closing again after completion is a no-op.
func assertStream4(t *testing.T) {
	tr := &pipeStreamTransport{rows: largeRowCount, done: make(chan struct{})}
	c := newStreamClient(t, tr)

	res, err := c.ExecuteQueryStreaming(context.Background(), "Samples", "BigTable | take 1000000", nil)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	tbl, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("expected a table: ok=%v err=%v", ok, err)
	}
	for i := 0; i < 5; i++ {
		if _, ok, err := tbl.NextRow(); err != nil || !ok {
			t.Fatalf("row %d: ok=%v err=%v", i, ok, err)
		}
	}

	_ = res.Close() // abort mid-stream

	select {
	case <-tr.done:
	case <-time.After(5 * time.Second):
		t.Fatal("producer did not stop after Close(); the transfer was not aborted")
	}
	if produced := atomic.LoadInt64(&tr.written); produced >= largeRowCount {
		t.Errorf("producer wrote %d rows; a cancelled stream must not drain all %d", produced, largeRowCount)
	}

	// Closing again after completion is a no-op.
	if err := res.Close(); err != nil {
		t.Errorf("second Close() = %v, want nil (no-op)", err)
	}
}

// STREAM-8: a field (Columns) arriving after Rows raises a typed error, not silence.
func assertStream8(t *testing.T, m streamingManifest) {
	exp := m.Query["v2_streaming_field_after_rows"].StreamingParseError
	if exp == nil {
		t.Fatal("manifest.query.v2_streaming_field_after_rows.streamingParseError not found")
	}

	c := mockClient(t, loadQueryFixture(t, "v2_streaming_field_after_rows.json"))
	res, err := c.ExecuteQueryStreaming(context.Background(), "Samples", "BigTable | take 1", nil)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	defer func() { _ = res.Close() }()

	tbl, ok, err := res.NextTable()
	if err != nil || !ok {
		t.Fatalf("expected a table: ok=%v err=%v", ok, err)
	}

	// No column names yet — Columns hasn't arrived — so read the row positionally.
	if _, ok, err := tbl.NextRow(); err != nil || !ok {
		t.Fatalf("first row: ok=%v err=%v", ok, err)
	}

	// Rows exhausted; the next read parses the tail, where Columns arrives.
	_, _, err = tbl.NextRow()
	if err == nil {
		t.Fatal("expected a typed error when Columns arrives after Rows, got nil")
	}
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("err = %T, want *QueryError", err)
	}
	if !strings.Contains(qe.Message, exp.MessageIncludes) {
		t.Errorf("error %q should contain %q", qe.Message, exp.MessageIncludes)
	}
}

// A table the result has advanced past with rows unread fails its reads with ErrStaleTable, without
// touching the next table, which still delivers all its rows. A table read to its end, or without a
// Rows array, stays quiet.
func TestStreamingStaleTable(t *testing.T) {
	table := func(id int, rows string) string {
		return fmt.Sprintf(`{"FrameType":"DataTable","TableId":%d,"TableKind":"PrimaryResult","TableName":"T%d",`+
			`"Columns":[{"ColumnName":"x","ColumnType":"int"}]%s}`, id, id, rows)
	}
	body := func(tables ...string) []byte {
		return []byte(`[{"FrameType":"DataSetHeader","Version":"v2.0"},` + strings.Join(tables, ",") +
			`,{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}]`)
	}
	open := func(t *testing.T, b []byte) *StreamingQueryResult {
		t.Helper()
		res, err := mockClient(t, b).ExecuteQueryStreaming(context.Background(), "Samples", "T", nil)
		if err != nil {
			t.Fatalf("ExecuteQueryStreaming: %v", err)
		}
		t.Cleanup(func() { _ = res.Close() })
		return res
	}
	next := func(t *testing.T, res *StreamingQueryResult) *StreamingTable {
		t.Helper()
		tbl, ok, err := res.NextTable()
		if err != nil || !ok {
			t.Fatalf("NextTable = %v, %v", ok, err)
		}
		return tbl
	}
	longs := func(t *testing.T, tbl *StreamingTable) []int64 {
		t.Helper()
		var out []int64
		for {
			row, ok, err := tbl.NextRow()
			if err != nil {
				t.Fatalf("NextRow: %v", err)
			}
			if !ok {
				return out
			}
			v, err := row.GetLong("x")
			if err != nil {
				t.Fatalf("GetLong: %v", err)
			}
			out = append(out, deref(t, v))
		}
	}
	a := table(0, `,"Rows":[[1],[2],[3]]`)
	b := table(1, `,"Rows":[[10],[20]]`)

	t.Run("unread rows fail and the next table keeps its rows", func(t *testing.T) {
		res := open(t, body(a, b))
		stale := next(t, res)
		if _, ok, err := stale.NextRow(); err != nil || !ok {
			t.Fatalf("first NextRow = %v, %v", ok, err)
		}
		cur := next(t, res)
		_, ok, err := stale.NextRow()
		if !errors.Is(err, ErrStaleTable) || ok {
			t.Fatalf("stale NextRow = %v, %v; want ErrStaleTable", ok, err)
		}
		// A misuse of the result, not a failure of the request: it is outside the Error family.
		if errors.As(err, new(Error)) {
			t.Errorf("stale error %v is an Error; want a plain error", err)
		}
		if !strings.Contains(err.Error(), `"T0"`) {
			t.Errorf("stale error %q does not name the table", err)
		}
		if _, err := stale.NextRows(2); !errors.Is(err, ErrStaleTable) {
			t.Fatalf("stale NextRows = %v; want ErrStaleTable", err)
		}
		if got := longs(t, cur); !slices.Equal(got, []int64{10, 20}) {
			t.Fatalf("current table rows = %v, want [10 20]", got)
		}
	})

	// The public API reads a row it has buffered at once, so this state is reachable only through the
	// unexported ensurePeek: a guard on the order of its checks, not a scenario a caller can build.
	t.Run("a table with a row read ahead fails too", func(t *testing.T) {
		res := open(t, body(a, b))
		stale := next(t, res)
		if ok, err := stale.ensurePeek(); err != nil || !ok {
			t.Fatalf("ensurePeek = %v, %v", ok, err)
		}
		next(t, res)
		if _, ok, err := stale.NextRow(); !errors.Is(err, ErrStaleTable) || ok {
			t.Fatalf("stale NextRow = %v, %v; want ErrStaleTable", ok, err)
		}
	})

	t.Run("a table read to its end or without rows stays quiet", func(t *testing.T) {
		res := open(t, body(a, table(1, ""), b))
		done := next(t, res)
		if got := longs(t, done); len(got) != 3 {
			t.Fatalf("rows = %v, want 3", got)
		}
		empty := next(t, res)
		for _, old := range []*StreamingTable{done, empty} {
			if _, ok, err := old.NextRow(); err != nil || ok {
				t.Fatalf("stale NextRow = %v, %v; want no more rows and no error", ok, err)
			}
		}
		cur := next(t, res)
		for _, old := range []*StreamingTable{done, empty} {
			if _, ok, err := old.NextRow(); err != nil || ok {
				t.Fatalf("stale NextRow = %v, %v; want no more rows and no error", ok, err)
			}
		}
		if got := longs(t, cur); !slices.Equal(got, []int64{10, 20}) {
			t.Fatalf("current table rows = %v, want [10 20]", got)
		}
	})

	// The read of a table's end reads ahead for the completion; on a table the result has moved past, that would
	// read the current table's rows.
	t.Run("a stale table never read to its end does not read ahead", func(t *testing.T) {
		res := open(t, body(a, table(1, ""), b))
		done := next(t, res)
		if got := longs(t, done); len(got) != 3 {
			t.Fatalf("rows = %v, want 3", got)
		}
		empty := next(t, res)
		cur := next(t, res)
		if _, ok, err := empty.NextRow(); err != nil || ok {
			t.Fatalf("stale NextRow = %v, %v; want no more rows and no error", ok, err)
		}
		if got := longs(t, cur); !slices.Equal(got, []int64{10, 20}) {
			t.Fatalf("current table rows = %v, want [10 20]", got)
		}
	})

	t.Run("an advance that fails still marks the table", func(t *testing.T) {
		for name, c := range map[string]struct{ tail, want string }{
			"completion with errors": {`{"FrameType":"DataSetCompletion","HasErrors":true,"Cancelled":false,` +
				`"OneApiErrors":[{"error":{"code":"Failed","message":"boom"}}]}`, "boom"},
			"unsupported frame": {`{"FrameType":"Mystery"}`, "Mystery"},
			"truncated body":    {`{"FrameType":"DataTable","TableId":1,`, "streaming query"},
		} {
			res := open(t, []byte(`[{"FrameType":"DataSetHeader","Version":"v2.0"},`+a+`,`+c.tail+`]`))
			stale := next(t, res)
			if _, ok, err := stale.NextRow(); err != nil || !ok {
				t.Fatalf("%s: first NextRow = %v, %v", name, ok, err)
			}
			if _, ok, err := res.NextTable(); err == nil || ok || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("%s: NextTable = %v, %v; want the frame's error", name, ok, err)
			}
			if _, _, err := stale.NextRow(); !errors.Is(err, ErrStaleTable) {
				t.Fatalf("%s: stale NextRow = %v; want ErrStaleTable", name, err)
			}
		}
	})

	t.Run("after Close a stale table fails with ErrClosed", func(t *testing.T) {
		res := open(t, body(a, b))
		stale := next(t, res)
		if _, ok, err := stale.NextRow(); err != nil || !ok {
			t.Fatalf("first NextRow = %v, %v", ok, err)
		}
		next(t, res)
		if err := res.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, _, err := stale.NextRow(); !errors.Is(err, ErrClosed) {
			t.Fatalf("stale NextRow after Close = %v; want ErrClosed", err)
		}
	})

	t.Run("the last table fails once the result completes", func(t *testing.T) {
		res := open(t, body(a))
		last := next(t, res)
		if _, ok, err := res.NextTable(); err != nil || ok {
			t.Fatalf("NextTable at the end = %v, %v", ok, err)
		}
		if _, _, err := last.NextRow(); !errors.Is(err, ErrStaleTable) {
			t.Fatalf("NextRow = %v; want ErrStaleTable", err)
		}
	})
}

// A result the engine cut at a limit ends with a completion error: the read that reaches the end of the last
// table's rows returns it, so a loop that reads the rows to their end and closes cannot take it for a complete
// result.
func TestStreamingCutResult(t *testing.T) {
	const cols = `"Columns":[{"ColumnName":"x","ColumnType":"int"}]`
	const cut = `{"FrameType":"DataSetCompletion","HasErrors":true,"Cancelled":false,` +
		`"OneApiErrors":[{"error":{"code":"LimitsExceeded","message":"record count limit"}}]}`
	const clean = `{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}`
	table := func(id int, rows string) string {
		return fmt.Sprintf(`{"FrameType":"DataTable","TableId":%d,"TableKind":"PrimaryResult","TableName":"T%d",%s%s}`,
			id, id, cols, rows)
	}
	open := func(t *testing.T, frames ...string) *StreamingQueryResult {
		t.Helper()
		body := []byte(`[{"FrameType":"DataSetHeader","Version":"v2.0"},` + strings.Join(frames, ",") + `]`)
		res, err := mockClient(t, body).ExecuteQueryStreaming(context.Background(), "Samples", "T", nil)
		if err != nil {
			t.Fatalf("ExecuteQueryStreaming: %v", err)
		}
		t.Cleanup(func() { _ = res.Close() })
		return res
	}
	first := func(t *testing.T, res *StreamingQueryResult) *StreamingTable {
		t.Helper()
		tbl, ok, err := res.NextTable()
		if err != nil || !ok {
			t.Fatalf("NextTable = %v, %v", ok, err)
		}
		return tbl
	}
	rows := `,"Rows":[[1],[2],[3]]`

	t.Run("the read of the end of the rows returns the error", func(t *testing.T) {
		res := open(t, table(0, rows), cut)
		tbl := first(t, res)
		n := 0
		var err error
		for {
			var ok bool
			if _, ok, err = tbl.NextRow(); err != nil || !ok {
				break
			}
			n++
		}
		if n != 3 || err == nil || !strings.Contains(err.Error(), "record count limit") {
			t.Fatalf("rows = %d, err = %v; want 3 rows, then the completion error", n, err)
		}
		if !res.HasErrors() {
			t.Error("HasErrors() should be true")
		}
		// Reported once.
		if _, ok, err := tbl.NextRow(); err != nil || ok {
			t.Fatalf("NextRow after the error = %v, %v; want no more rows and no error", ok, err)
		}
		if _, ok, err := res.NextTable(); err != nil || ok {
			t.Fatalf("NextTable after the error = %v, %v; want (false, nil)", ok, err)
		}
	})

	t.Run("NextRows returns the rows it read with the error", func(t *testing.T) {
		res := open(t, table(0, rows), cut)
		got, err := first(t, res).NextRows(10)
		if len(got) != 3 || err == nil || !strings.Contains(err.Error(), "record count limit") {
			t.Fatalf("NextRows = %d rows, %v; want 3 rows and the completion error", len(got), err)
		}
	})

	t.Run("a table with no rows returns the error on its first read", func(t *testing.T) {
		res := open(t, table(0, ""), cut)
		if _, ok, err := first(t, res).NextRow(); ok || err == nil || !strings.Contains(err.Error(), "record count limit") {
			t.Fatalf("NextRow = %v, %v; want the completion error", ok, err)
		}
	})

	t.Run("a next table is kept for NextTable and a clean completion stays quiet", func(t *testing.T) {
		res := open(t, table(0, rows), table(1, `,"Rows":[[10]]`), clean)
		var names []string
		for {
			tbl, ok, err := res.NextTable()
			if err != nil {
				t.Fatalf("NextTable: %v", err)
			}
			if !ok {
				break
			}
			names = append(names, tbl.TableName())
			drainRows(t, tbl)
		}
		if !slices.Equal(names, []string{"T0", "T1"}) {
			t.Fatalf("tables = %v, want [T0 T1]", names)
		}
		if res.HasErrors() {
			t.Error("HasErrors() should be false")
		}
	})

	t.Run("closing before the end of the rows reads nothing ahead", func(t *testing.T) {
		res := open(t, table(0, rows), cut)
		tbl := first(t, res)
		if _, ok, err := tbl.NextRow(); err != nil || !ok {
			t.Fatalf("NextRow = %v, %v", ok, err)
		}
		if err := res.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if res.HasErrors() {
			t.Error("a result closed early was never read to its completion")
		}
	})

	// STREAM-12: closing is not a check. A table whose rows end without any row (no Rows array) is not read ahead
	// once the result is closed, even though its end was never read.
	t.Run("closing before the end of a table with no rows reads nothing ahead", func(t *testing.T) {
		res := open(t, table(0, ""), cut)
		tbl := first(t, res)
		if err := res.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, ok, err := tbl.NextRow(); err != nil || ok {
			t.Fatalf("NextRow after Close = %v, %v; want no more rows and no error", ok, err)
		}
		if res.HasErrors() {
			t.Error("a result closed early was never read to its completion")
		}
	})

	// STREAM-12: a read-ahead that meets a malformed or unexpected frame instead of a completion fails the same way,
	// typed and once, after the rows that arrived.
	t.Run("a read-ahead that fails reports the error once", func(t *testing.T) {
		for name, tail := range map[string]string{
			"second header": `{"FrameType":"DataSetHeader","Version":"v2.0"}`,
			"unknown frame": `{"FrameType":"Weird"}`,
			"cut mid-frame": `{"FrameType":"DataTable","TableId":1,`,
		} {
			res := open(t, table(0, rows), tail)
			tbl := first(t, res)
			n := 0
			var err error
			for {
				var ok bool
				if _, ok, err = tbl.NextRow(); err != nil || !ok {
					break
				}
				n++
			}
			var qe *QueryError
			if n != 3 || !errors.As(err, &qe) {
				t.Fatalf("%s: rows = %d, err = %v; want 3 rows, then a *QueryError", name, n, err)
			}
			if _, ok, err := tbl.NextRow(); err != nil || ok {
				t.Fatalf("%s: NextRow after the error = %v, %v; want no more rows and no error", name, ok, err)
			}
			if _, ok, err := res.NextTable(); err != nil || ok {
				t.Fatalf("%s: NextTable after the error = %v, %v; want (false, nil)", name, ok, err)
			}
		}
	})
}
