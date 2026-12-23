package queryclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"

	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/internal/lifecycle"
	"go.edelbyte.io/sdk/internal/retrier"
	"go.edelbyte.io/sdk/internal/wire"
)

// ExecuteQueryStreaming runs a KQL query and returns a pull-based, lazily parsed
// result over the v2 frame stream. Tables and
// rows are parsed exactly when the caller asks for the next one via
// StreamingQueryResult.NextTable / StreamingTable.NextRow, so peak memory does not
// scale with row count: no full-response buffering, no per-table row-list
// materialization.
//
// The caller MUST Close the returned result (a deferred Close is idiomatic) to
// release the underlying HTTP connection if it does not consume the stream to
// completion; cancelling ctx also aborts the transfer. The existing
// buffered ExecuteQuery is unchanged.
func (c *V2QueryClient) ExecuteQueryStreaming(ctx context.Context, database, kqlQuery string, properties *ClientRequestProperties) (*StreamingQueryResult, error) {
	co, err := c.resolveCall(database, properties, "query", readWrite)
	if err != nil {
		return nil, err
	}

	req := &wire.QueryRequest{
		Csl:        kqlQuery,
		Db:         co.database,
		Dialect:    co.dialect,
		Properties: co.properties,
	}
	params := wire.Headers{
		ClientRequestID: co.clientRequestID,
	}

	// Debug-verbosity diagnostics: one line per
	// request/frame/table-close/refusal, guarded so the message is never built when
	// disabled — Debug() otherwise evaluates its args unconditionally.
	log := c.logger()
	if log.Enabled(ctx, slog.LevelDebug) {
		log.DebugContext(ctx, "edelbyte: streaming query request",
			"correlationID", co.clientRequestID, "database", co.database, "queryLength", len(kqlQuery))
	}

	// The context outlives this call: Close ends the open stream; the result releases it when done.
	rctx, release, err := c.life.Begin(ctx)
	if err != nil {
		return nil, closedRefusal("executeQueryStreaming")
	}
	// Only the send: a failure while the result is read is never sent again.
	resp, err := send(rctx, c, retrier.ReadOnly, co.clientRequestID, func(actx context.Context) (*http.Response, error) {
		resp, err := c.rest.QueryStream(actx, req, params)
		if err != nil {
			return nil, c.dropRejected(callError(ctx, rctx, "executeQueryStreaming", co.clientRequestID, 0, err))
		}
		return resp, nil
	})
	if err != nil {
		release()
		return nil, err
	}
	// Cut the stream on Close even if nobody reads again: no wait for the idle timeout.
	context.AfterFunc(rctx, func() {
		_ = resp.Body.Close()
		release()
	})
	res := newStreamingQueryResult(rctx, log, resp.Body, release, co.clientRequestID)
	res.scanner.caller = ctx
	return res, nil
}

// StreamParseError is returned when the v2 frame byte stream does not match the
// expected structural grammar. It is normalized to a *QueryError before reaching
// the caller.
type StreamParseError struct{ Message string }

func (e *StreamParseError) Error() string { return e.Message }

// ErrStaleTable is wrapped by the error of a row read on a StreamingTable that NextTable has moved
// past before its rows were read to the end (a plain error, not a *QueryError; match it with
// errors.Is). The table shares the response with the next one, so reading on would return that
// table's rows.
var ErrStaleTable = errors.New("streaming table is no longer current")

// wrapStreamError normalizes any error raised while reading the stream into a typed
// SDK error: an already-typed *QueryError passes through, a
// context cancellation/deadline passes through (the idiomatic Go cancel signal), a
// structural *StreamParseError becomes a *QueryError, and anything else a generic
// *QueryError. Callers never see a raw json.SyntaxError or io error. The status line arrived
// (200), so a body the server sent malformed is the service's failure and a body the connection
// cut is the transport's.
func wrapStreamError(e error, requestID string) error {
	if e == nil {
		return nil
	}
	var qe *QueryError
	if errors.As(e, &qe) {
		return e
	}
	if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
		return e
	}
	var spe *StreamParseError
	if errors.As(e, &spe) {
		return &QueryError{StatusCode: http.StatusOK, Message: "malformed streaming query response: " + spe.Message,
			RequestID: requestID, Cause: e, origin: failure.Service}
	}
	origin := failure.Transport
	var syntax *json.SyntaxError
	var typed *json.UnmarshalTypeError
	if errors.As(e, &syntax) || errors.As(e, &typed) {
		origin = failure.Service
	}
	return &QueryError{StatusCode: http.StatusOK, Message: "streaming query failed", RequestID: requestID, Cause: e,
		origin: origin}
}

// wrapStreamErrorIn is wrapStreamError, but a read cut by closing the client or the result fails with ErrClosed.
func wrapStreamErrorIn(ctx context.Context, s *streamScanner, e error, requestID string) error {
	if e != nil && lifecycle.Closed(ctx) {
		return closedDuringCall("streaming query", requestID, http.StatusOK)
	}
	if e != nil && s.closedByCaller.Load() {
		return resultClosed(requestID)
	}
	// The caller's own cancellation or deadline cut the read: the body closed under it, so the read error is the
	// connection's, but what the caller asked for is the context error, as on every other call.
	if e != nil && s.caller != nil && s.caller.Err() != nil {
		return fmt.Errorf("edelbyte: streaming query: %w", s.caller.Err())
	}
	return wrapStreamError(e, requestID)
}

// resultClosed is the error of a read on, or cut by, a closed StreamingQueryResult.
func resultClosed(requestID string) error {
	return &QueryError{StatusCode: http.StatusOK, Message: "streaming query: result is closed", RequestID: requestID,
		Cause: ErrClosed, origin: failure.Transport}
}

// staleTable is the error of a row read on a table the result has advanced past with rows unread. A
// plain error, not a *QueryError: the request ran and answered, so no origin or status describes it, and
// the misuse is the caller's, like a batch size that is not positive.
func staleTable(tableName string) error {
	return fmt.Errorf("edelbyte: streaming query: table %q: NextTable moved past it before its rows were read to the end: %w",
		tableName, ErrStaleTable)
}

// rawFrame is one v2 frame with its scalar fields decoded and its Rows array left
// unread (drained lazily by the scanner).
type rawFrame struct {
	frameType    string
	tableID      *int
	tableKind    string
	tableName    string
	columns      []ResultColumn
	version      string
	hasErrors    bool
	cancelled    bool
	oneAPIErrors json.RawMessage
	hasRows      bool
}

// streamScanner is a pull scanner over the v2 frame array
// [DataSetHeader, DataTable*, DataSetCompletion]. It walks the outer array frame by
// frame with encoding/json.Decoder, reading each DataTable frame's Rows array one
// element at a time (Decoder.Decode per row) rather than materializing it whole.
type streamScanner struct {
	body     io.ReadCloser
	dec      *json.Decoder
	started  bool
	rowsOpen bool
	finished bool
	// closedByCaller is set by StreamingQueryResult.Close, which may run on another goroutine than the read it cuts.
	closedByCaller atomic.Bool
	// caller is the context the caller passed to ExecuteQueryStreaming; nil in tests that build a result by hand. The
	// call's own context ends when the stream is released, so only this one says that the caller cancelled.
	caller context.Context
}

func newStreamScanner(body io.ReadCloser) *streamScanner {
	return &streamScanner{body: body, dec: json.NewDecoder(body)}
}

// nextFrame advances to the next frame, first auto-skipping any unread rows of the
// previous frame. Returns (nil, nil) once the outer array is exhausted.
func (s *streamScanner) nextFrame() (*rawFrame, error) {
	if s.rowsOpen {
		if err := s.skipRemainingRows(); err != nil {
			return nil, err
		}
	}
	if s.finished {
		return nil, nil
	}
	if !s.started {
		if err := s.expectDelim('['); err != nil {
			return nil, err
		}
		s.started = true
	}
	if !s.dec.More() {
		if _, err := s.dec.Token(); err != nil { // consume ']'
			return nil, ioErr(err)
		}
		s.finished = true
		return nil, nil
	}
	return s.readFrameObject()
}

func (s *streamScanner) readFrameObject() (*rawFrame, error) {
	if err := s.expectDelim('{'); err != nil {
		return nil, err
	}
	f := &rawFrame{}
	for s.dec.More() {
		keyTok, err := s.dec.Token()
		if err != nil {
			return nil, ioErr(err)
		}
		key, _ := keyTok.(string)
		if key == "Rows" {
			if err := s.expectDelim('['); err != nil {
				return nil, err
			}
			f.hasRows = true
			s.rowsOpen = true
			// Stop here; the object's tail (rare trailing fields + '}') is finished
			// once the caller drains the Rows array.
			return f, nil
		}
		var raw json.RawMessage
		if err := s.dec.Decode(&raw); err != nil {
			return nil, ioErr(err)
		}
		switch key {
		case "FrameType":
			_ = json.Unmarshal(raw, &f.frameType)
		case "TableId":
			var id int
			if json.Unmarshal(raw, &id) == nil {
				f.tableID = &id
			}
		case "TableKind":
			_ = json.Unmarshal(raw, &f.tableKind)
		case "TableName":
			_ = json.Unmarshal(raw, &f.tableName)
		case "Columns":
			_ = json.Unmarshal(raw, &f.columns)
		case "Version":
			_ = json.Unmarshal(raw, &f.version)
		case "HasErrors":
			_ = json.Unmarshal(raw, &f.hasErrors)
		case "Cancelled":
			_ = json.Unmarshal(raw, &f.cancelled)
		case "OneApiErrors":
			f.oneAPIErrors = raw
		default:
			// Forward-compatible: unknown fields are consumed and ignored.
		}
	}
	if _, err := s.dec.Token(); err != nil { // consume '}'
		return nil, ioErr(err)
	}
	return f, nil
}

// nextRawRow returns the next row's cells, or (nil, false, nil) at the end of the
// current Rows array (after which the frame's trailing tokens are consumed).
func (s *streamScanner) nextRawRow() ([]json.RawMessage, bool, error) {
	if !s.rowsOpen {
		return nil, false, &StreamParseError{Message: "no Rows array is currently open"}
	}
	if !s.dec.More() {
		if _, err := s.dec.Token(); err != nil { // consume ']'
			return nil, false, ioErr(err)
		}
		s.rowsOpen = false
		if err := s.finishFrameTail(); err != nil {
			return nil, false, err
		}
		return nil, false, nil
	}
	var cells []json.RawMessage
	if err := s.dec.Decode(&cells); err != nil {
		return nil, false, ioErr(err)
	}
	row := make([]json.RawMessage, len(cells))
	for i, c := range cells {
		row[i] = json.RawMessage(c)
	}
	return row, true, nil
}

// skipRemainingRows drains and discards any unread rows (the caller advanced to the
// next table early) by skipping tokens, never materializing rows.
func (s *streamScanner) skipRemainingRows() error {
	for {
		_, ok, err := s.nextRawRow()
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
	}
}

// semanticTailFields are recognized frame fields. One arriving after Rows (e.g. Columns)
// would misrepresent the frame if silently discarded (conformance scenario STREAM-8).
var semanticTailFields = map[string]bool{
	"FrameType": true,
	"Columns":   true,
	"TableId":   true,
	"TableKind": true,
	"TableName": true,
	"Version":   true,
	"Rows":      true,
}

// finishFrameTail consumes any trailing fields after a Rows array plus the frame's
// closing '}'. The engine emits Rows last, so there is normally nothing to skip.
func (s *streamScanner) finishFrameTail() error {
	for s.dec.More() {
		keyTok, err := s.dec.Token() // trailing field name
		if err != nil {
			return ioErr(err)
		}
		key, _ := keyTok.(string)
		var raw json.RawMessage
		if err := s.dec.Decode(&raw); err != nil { // trailing field value
			return ioErr(err)
		}
		if semanticTailFields[key] {
			return &StreamParseError{Message: fmt.Sprintf("frame field %q arrived after Rows, which is unsupported", key)}
		}
	}
	if _, err := s.dec.Token(); err != nil { // consume '}'
		return ioErr(err)
	}
	return nil
}

func (s *streamScanner) expectDelim(d json.Delim) error {
	tok, err := s.dec.Token()
	if err != nil {
		return ioErr(err)
	}
	got, ok := tok.(json.Delim)
	if !ok || got != d {
		return &StreamParseError{Message: fmt.Sprintf("expected %q, found %v", d, tok)}
	}
	return nil
}

// ioErr passes context and already-typed errors through unchanged and wraps a JSON
// syntax error as a structural *StreamParseError.
func ioErr(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var qe *QueryError
	if errors.As(err, &qe) {
		return err
	}
	var spe *StreamParseError
	if errors.As(err, &spe) {
		return err
	}
	var syn *json.SyntaxError
	if errors.As(err, &syn) {
		return &StreamParseError{Message: err.Error()}
	}
	return err
}

// StreamingTable is one table within a StreamingQueryResult. Rows are pulled from
// the underlying scanner lazily; NextRow never decodes ahead of what the caller
// asked for. Valid only while its parent result is positioned on it: once NextTable has moved
// past it, a read of a table whose rows were not read to the end (until NextRow reports no
// more rows) returns an error wrapping ErrStaleTable. A table read to its end, or with no
// rows, keeps reporting no more rows. After Close, a read of a table with rows unread fails with
// ErrClosed instead of ErrStaleTable.
//
// Read the rows until NextRow reports no more rows: that read also checks how the response ended, and
// returns the error when the engine cut the result short (for example at its record or size limit), so a
// truncated table is never mistaken for a complete one. The rows read before the error remain valid. Stopping
// before NextRow reports no more rows, or closing the result early, abandons the rest of the response unchecked.
type StreamingTable struct {
	tableID   *int
	tableName string
	tableKind TableKind
	columns   []ResultColumn

	scanner   *streamScanner
	schema    *tableSchema
	peeked    []json.RawMessage
	hasPeeked bool
	exhausted bool
	ended     bool // the rows ran out normally, not by an error
	stale     bool // NextTable has moved past this table

	// Runs once, when the rows end: reads what follows the table, so a completion error is returned there.
	onRowsEnded func() error
	endChecked  bool

	ctx       context.Context // for the table-close debug line only
	log       *slog.Logger
	requestID string
	rowCount  int
}

func newStreamingTable(ctx context.Context, log *slog.Logger, scanner *streamScanner, f *rawFrame, requestID string, onRowsEnded func() error) *StreamingTable {
	t := &StreamingTable{
		onRowsEnded: onRowsEnded,
		tableID:     f.tableID,
		tableName:   f.tableName,
		tableKind:   TableKind(f.tableKind),
		columns:     f.columns,
		scanner:     scanner,
		schema:      newTableSchema(f.columns),
		// A DataTable frame with no Rows array has no rows to pull.
		exhausted: !f.hasRows,
		ended:     !f.hasRows,
		ctx:       ctx,
		log:       log,
		requestID: requestID,
	}
	if t.exhausted {
		t.logClosed()
	}
	return t
}

// logClosed emits the row-total debug line once, guarded so it costs nothing when
// diagnostics are disabled.
func (t *StreamingTable) logClosed() {
	if !t.log.Enabled(t.ctx, slog.LevelDebug) {
		return
	}
	t.log.DebugContext(t.ctx, "edelbyte: streaming table closed", "tableName", t.tableName, "rows", t.rowCount)
}

// TableName returns the server-assigned table name (opaque; do not hardcode against it).
func (t *StreamingTable) TableName() string { return t.tableName }

// TableKind returns the v2 table kind (e.g. "PrimaryResult"), or "" if absent.
func (t *StreamingTable) TableKind() TableKind { return t.tableKind }

// TableID returns the v2 table ordinal and true, or (0, false) when absent.
func (t *StreamingTable) TableID() (int, bool) {
	if t.tableID == nil {
		return 0, false
	}
	return *t.tableID, true
}

// Columns returns the table's columns, available before any rows are read.
func (t *StreamingTable) Columns() []ResultColumn { return t.columns }

// ColumnNames returns the column names in schema order.
func (t *StreamingTable) ColumnNames() []string { return t.schema.columns }

func (t *StreamingTable) ensurePeek() (bool, error) {
	// A table read to its end stays ended after Close (STREAM-4: closing then is a no-op);
	// any other read after Close fails, so a row already buffered is not handed out.
	if t.ended {
		// The first time, the completion that follows is read: it fails when the engine cut the result. Not on a
		// table the result has moved past, whose scanner serves the next table, nor after Close.
		if t.stale || t.scanner.closedByCaller.Load() {
			return false, nil
		}
		return t.rowsEnd()
	}
	if t.scanner.closedByCaller.Load() {
		return false, resultClosed(t.requestID)
	}

	if t.exhausted {
		return false, nil
	}
	// The scanner now serves the next table: neither a buffered row nor a read may be handed out.
	if t.stale {
		return false, staleTable(t.tableName)
	}
	if t.hasPeeked {
		return true, nil
	}
	row, ok, err := t.scanner.nextRawRow()
	if err != nil {
		t.exhausted = true
		return false, wrapStreamErrorIn(t.ctx, t.scanner, err, t.requestID)
	}
	if !ok {
		t.exhausted = true
		t.ended = true
		t.logClosed()
		return t.rowsEnd()
	}
	t.peeked = row
	t.hasPeeked = true
	t.rowCount++
	return true, nil
}

// rowsEnd reports that the rows have ended. The first time, it reads the completion that follows and returns its
// error when the engine cut the result (a limit, a failed shard), so the end of the rows is never taken for the
// end of the result.
func (t *StreamingTable) rowsEnd() (bool, error) {
	if !t.endChecked {
		t.endChecked = true
		if t.onRowsEnded != nil {
			if err := t.onRowsEnded(); err != nil {
				return false, err
			}
		}
	}
	return false, nil
}

// NextRow pulls and decodes exactly one row. It returns (row, true, nil) for a row,
// (nil, false, nil) once the table is exhausted, and (nil, false, err) on a parse or
// transport error.
func (t *StreamingTable) NextRow() (Row, bool, error) {
	ok, err := t.ensurePeek()
	if err != nil || !ok {
		return nil, false, err
	}
	row := t.peeked
	t.peeked = nil
	t.hasPeeked = false
	return &rowImpl{schema: t.schema, data: row}, true, nil
}

// NextRows pulls up to batchSize rows as a chunked-processing convenience. It
// returns fewer (including empty) when the table is exhausted before the batch
// fills. Rows are still pulled lazily one at a time under the hood; this is not a
// memory-safety mechanism. batchSize must be a positive integer.
func (t *StreamingTable) NextRows(batchSize int) ([]Row, error) {
	if batchSize <= 0 {
		return nil, fmt.Errorf("edelbyte: batchSize must be a positive integer, got %d", batchSize)
	}
	out := make([]Row, 0, batchSize)
	for len(out) < batchSize {
		row, ok, err := t.NextRow()
		if err != nil {
			return out, err
		}
		if !ok {
			break
		}
		out = append(out, row)
	}
	return out, nil
}

// IsExhausted reports whether all rows in this table have been consumed.
func (t *StreamingTable) IsExhausted() bool { return t.exhausted }

// StreamingQueryResult is a pull-based, closeable handle over a v2 query response.
// Advance with NextTable, iterate rows via the returned StreamingTable, and Close to
// abort the transfer early.
type StreamingQueryResult struct {
	scanner         *streamScanner
	version         string
	sawHeader       bool
	current         *StreamingTable
	pending         *rawFrame // the next DataTable, read ahead when the previous table's rows ended
	completed       bool
	closeOnce       sync.Once
	cancelled       bool
	hasErrors       bool
	oneAPIErrorsRaw json.RawMessage

	ctx       context.Context // for frame-read/table-close/refusal debug lines
	log       *slog.Logger
	release   context.CancelFunc
	requestID string
}

func newStreamingQueryResult(ctx context.Context, log *slog.Logger, body io.ReadCloser, release context.CancelFunc, requestID string) *StreamingQueryResult {
	return &StreamingQueryResult{scanner: newStreamScanner(body), ctx: ctx, log: log, release: release, requestID: requestID}
}

// Version returns the protocol version from the DataSetHeader frame (e.g. "v2.0"),
// once the first NextTable call has read it.
func (r *StreamingQueryResult) Version() string { return r.version }

// HasErrors reports whether the DataSetCompletion frame flagged a partial failure
// (valid once the stream has completed).
func (r *StreamingQueryResult) HasErrors() bool { return r.hasErrors }

// Cancelled reports whether the DataSetCompletion frame reported a server-side
// cancellation (valid once the stream has completed).
func (r *StreamingQueryResult) Cancelled() bool { return r.cancelled }

// NextTable advances to the next table, discarding any unread rows of the previous
// table by skipping tokens (never by materializing rows); a read of that table with rows
// unread then returns an error wrapping ErrStaleTable. It returns
// (table, true, nil) for a table and (nil, false, nil) once the response completes.
//
// It returns (nil, false, err) if the DataSetCompletion frame reports a partial
// failure or the response is malformed; rows already delivered before that point
// remain valid. A completion error that follows the last table is returned by the read that reaches the end
// of that table (NextRow reporting no more rows), so a truncated result is never mistaken for a complete one;
// after it was returned, NextTable reports the response complete.
func (r *StreamingQueryResult) NextTable() (*StreamingTable, bool, error) {
	// The previous table shares this response: from here its unread rows are gone, and it must not
	// read the next table's. Marked first, so it is stale however this call ends.
	if r.current != nil {
		r.current.stale = true
	}
	if r.completed && r.pending == nil || r.scanner.closedByCaller.Load() {
		return nil, false, nil
	}
	frame := r.pending
	r.pending = nil
	if frame == nil {
		var err error
		if frame, err = r.readUntilTable(); err != nil || frame == nil {
			return nil, false, err
		}
	}
	t := newStreamingTable(r.ctx, r.log, r.scanner, frame, r.requestID, r.readAhead)
	r.current = t
	return t, true, nil
}

// readAhead is called by a table when its rows end. It reads the frame after the table now, so a completion
// error that follows the last table fails that read instead of waiting for a NextTable the caller may never
// make: a loop over the rows that stops at the end of the last table and closes the stream would otherwise take
// a result cut at an engine limit for a complete one. A next table is kept for NextTable; a clean completion is
// recorded.
func (r *StreamingQueryResult) readAhead() error {
	if r.completed || r.pending != nil {
		return nil
	}
	frame, err := r.readUntilTable()
	r.pending = frame
	return err
}

// readUntilTable reads frames up to the next DataTable and returns it, or (nil, nil) once the response has
// completed cleanly.
func (r *StreamingQueryResult) readUntilTable() (*rawFrame, error) {
	if r.completed {
		return nil, nil
	}
	for {
		frame, err := r.scanner.nextFrame()
		if err != nil {
			r.logRefusal(err)
			r.markDone()
			return nil, wrapStreamErrorIn(r.ctx, r.scanner, err, r.requestID)
		}
		if frame == nil {
			r.markDone()
			return nil, nil
		}
		switch frame.frameType {
		case "DataSetHeader":
			if r.sawHeader {
				r.markDone()
				return nil, &QueryError{StatusCode: http.StatusOK, Message: "malformed streaming query response: multiple DataSetHeader frames", RequestID: r.requestID, origin: failure.Service}
			}
			r.sawHeader = true
			r.version = frame.version
		case "DataTable":
			r.logFrame(frame)
			return frame, nil
		case "DataSetCompletion":
			r.cancelled = frame.cancelled
			r.hasErrors = frame.hasErrors
			r.oneAPIErrorsRaw = frame.oneAPIErrors
			r.markDone()
			if frame.hasErrors {
				return nil, inBandV2Error("streaming query completed with errors: ", r.oneAPIErrors(), r.requestID, false)
			}
			return nil, nil
		default:
			r.markDone()
			return nil, &QueryError{Message: fmt.Sprintf(
				"unsupported streaming frame type %q: progressive multi-fragment framing is not supported by the engine",
				frame.frameType), RequestID: r.requestID, StatusCode: http.StatusOK, origin: failure.Service}
		}
	}
}

// Table returns the current table, valid after NextTable returned (table, true, nil).
func (r *StreamingQueryResult) Table() *StreamingTable { return r.current }

// Close aborts the underlying HTTP transfer if it has not finished; it is a no-op
// once the stream has completed or been closed (idempotent). Closing releases the
// connection rather than draining it. A row read that Close cuts, or one after it, fails with
// ErrClosed as its cause.
func (r *StreamingQueryResult) Close() error {
	// Close may run on another goroutine than NextTable, so it writes only the atomic flag and
	// the once-guarded body close, never the reader's state.
	r.scanner.closedByCaller.Store(true)
	r.closeOnce.Do(r.closeBody)
	return nil
}

// markDone marks the stream done and closes the body once, aborting the transfer if it is open.
func (r *StreamingQueryResult) markDone() {
	r.completed = true
	r.closeOnce.Do(r.closeBody)
}

func (r *StreamingQueryResult) closeBody() {
	_ = r.scanner.body.Close()
	if r.release != nil {
		r.release()
	}
}

// logFrame emits the per-frame debug line, guarded so it costs nothing when
// diagnostics are disabled.
func (r *StreamingQueryResult) logFrame(f *rawFrame) {
	if !r.log.Enabled(r.ctx, slog.LevelDebug) {
		return
	}
	r.log.DebugContext(r.ctx, "edelbyte: streaming query frame", "frameType", f.frameType, "tableName", f.tableName)
}

// logRefusal emits the parse-position debug line on a refusal, guarded so it costs
// nothing when disabled. The exception message
// raised alongside it (via wrapStreamError) is unchanged by this line.
func (r *StreamingQueryResult) logRefusal(err error) {
	if !r.log.Enabled(r.ctx, slog.LevelDebug) {
		return
	}
	r.log.DebugContext(r.ctx, "edelbyte: streaming query refusal",
		"offset", r.scanner.dec.InputOffset(), "eof", errors.Is(err, io.EOF), "cause", err.Error())
}

// oneAPIErrors is the OneApiErrors array of the DataSetCompletion frame (best-effort, tolerant).
func (r *StreamingQueryResult) oneAPIErrors() []wire.ErrorEnvelope {
	var envs []wire.ErrorEnvelope
	if len(r.oneAPIErrorsRaw) > 0 {
		_ = json.Unmarshal(r.oneAPIErrorsRaw, &envs)
	}
	return envs
}
