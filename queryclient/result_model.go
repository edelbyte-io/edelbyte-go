package queryclient

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/internal/wire"
)

// --- Sentinel errors ---

// ErrColumnNotFound is returned when a column name does not exist in the table schema.
var ErrColumnNotFound = errors.New("column not found")

// ErrTypeMismatch is returned when a typed accessor cannot convert the column value.
var ErrTypeMismatch = errors.New("type mismatch")

// --- Row ---

// Row provides typed, null-aware access to a single result row.
//
// Typed accessors return a pointer: nil for a null cell (and for a row shorter than its column
// list), never a default such as 0 or "". They return (nil, ErrColumnNotFound) for unknown columns
// and (nil, ErrTypeMismatch) for unconvertible values. IsNull returns (false, ErrColumnNotFound)
// for unknown columns.
type Row interface {
	// GetString returns the column value as a string, or nil if null.
	GetString(col string) (*string, error)
	// GetLong returns the column value as int64, or nil if null.
	GetLong(col string) (*int64, error)
	// GetDouble returns the column value as float64, or nil if null.
	GetDouble(col string) (*float64, error)
	// GetBool returns the column value as bool, or nil if null.
	GetBool(col string) (*bool, error)
	// GetInstant parses the column value as an ISO 8601 datetime and returns time.Time, or nil if null.
	GetInstant(col string) (*time.Time, error)
	// GetDuration parses the column value as an ISO 8601 timespan and returns time.Duration, or nil if null.
	GetDuration(col string) (*time.Duration, error)
	// IsNull returns true when the server value for this column is JSON null.
	IsNull(col string) (bool, error)
	// ColumnNames returns the column names in schema order.
	ColumnNames() []string
	// GetObject returns the column value as a natural Go type (string/bool/int64/float64/nil);
	// a structured (dynamic) value is returned as its raw JSON string.
	GetObject(col string) (any, error)
	// GetParsed returns the column value with structure intact: a dynamic
	// object decodes to map[string]any, an array to []any, scalars to their natural Go type,
	// and a null cell to nil. Unlike GetObject it does not stringify structured values.
	GetParsed(col string) (any, error)
	// GetRawJSON returns the raw JSON bytes for the column value, or nil if null.
	GetRawJSON(col string) ([]byte, error)
}

// tableSchema caches column index lookup for all rows in a table.
type tableSchema struct {
	columns []string
	index   map[string]int
}

func newTableSchema(cols []ResultColumn) *tableSchema {
	names := make([]string, len(cols))
	idx := make(map[string]int, len(cols))
	for i, c := range cols {
		names[i] = c.ColumnName
		idx[c.ColumnName] = i
	}
	return &tableSchema{columns: names, index: idx}
}

// rowImpl is the internal Row implementation.
type rowImpl struct {
	schema *tableSchema
	data   []json.RawMessage
}

func (r *rowImpl) resolve(col string) (json.RawMessage, error) {
	idx, ok := r.schema.index[col]
	if !ok {
		return nil, fmt.Errorf("%w: %q (available: %s)", ErrColumnNotFound, col, strings.Join(r.schema.columns, ", "))
	}
	if idx >= len(r.data) {
		return nil, nil
	}
	return r.data[idx], nil
}

func (r *rowImpl) ColumnNames() []string { return r.schema.columns }

func (r *rowImpl) IsNull(col string) (bool, error) {
	raw, err := r.resolve(col)
	if err != nil {
		return false, err
	}
	return isJSONNull(raw), nil
}

// decode returns the cell as a T, or nil for a null cell.
func decode[T any](r *rowImpl, col string) (*T, error) {
	raw, err := r.resolve(col)
	if err != nil || isJSONNull(raw) {
		return nil, err
	}
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf("%w: column %q value %s cannot be converted to %T: %v", ErrTypeMismatch, col, raw, v, err)
	}
	return &v, nil
}

func (r *rowImpl) GetString(col string) (*string, error) {
	raw, err := r.resolve(col)
	if err != nil || isJSONNull(raw) {
		return nil, err
	}
	var s string
	if json.Unmarshal(raw, &s) != nil {
		s = string(raw) // a bare non-string scalar: its text
	}
	return &s, nil
}

func (r *rowImpl) GetLong(col string) (*int64, error)     { return decode[int64](r, col) }
func (r *rowImpl) GetDouble(col string) (*float64, error) { return decode[float64](r, col) }
func (r *rowImpl) GetBool(col string) (*bool, error)      { return decode[bool](r, col) }

func (r *rowImpl) GetInstant(col string) (*time.Time, error) {
	s, err := decode[string](r, col)
	if err != nil || s == nil {
		return nil, err
	}
	if *s == "" {
		return nil, fmt.Errorf("%w: column %q value is a non-null empty string, not a datetime", ErrTypeMismatch, col)
	}
	t, err := time.Parse(time.RFC3339Nano, *s)
	if err != nil {
		return nil, fmt.Errorf("%w: column %q value %q cannot be parsed as datetime (RFC3339): %v", ErrTypeMismatch, col, *s, err)
	}
	return &t, nil
}

func (r *rowImpl) GetDuration(col string) (*time.Duration, error) {
	s, err := decode[string](r, col)
	if err != nil || s == nil {
		return nil, err
	}
	if *s == "" {
		return nil, fmt.Errorf("%w: column %q value is a non-null empty string, not a timespan", ErrTypeMismatch, col)
	}
	// The timespan format [d.]hh:mm:ss[.fffffff] is what the engine returns; ISO 8601 is for durations built by hand.
	d, err := parseTimespan(*s)
	if err != nil {
		var isoErr error
		if d, isoErr = parseISODuration(*s); isoErr != nil {
			return nil, fmt.Errorf("%w: column %q value %q cannot be parsed as timespan (expected [d.]hh:mm:ss[.f] or ISO 8601): %v", ErrTypeMismatch, col, *s, isoErr)
		}
	}
	return &d, nil
}

func (r *rowImpl) GetObject(col string) (any, error) {
	raw, err := r.resolve(col)
	if err != nil {
		return nil, err
	}
	if isJSONNull(raw) {
		return nil, nil
	}
	// Attempt typed decoding: bool, int64, float64, string, then raw.
	var b bool
	if err := json.Unmarshal(raw, &b); err == nil {
		// Check it's actually a JSON boolean, not a number that happens to parse as bool.
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "true" || trimmed == "false" {
			return b, nil
		}
	}
	var i int64
	if err := json.Unmarshal(raw, &i); err == nil {
		if !strings.ContainsAny(string(raw), ".eE") {
			return i, nil
		}
	}
	var f float64
	if err := json.Unmarshal(raw, &f); err == nil {
		if strings.ContainsAny(string(raw), ".eE") {
			return f, nil
		}
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	// Structured value (object/array): return raw JSON string.
	return string(raw), nil
}

func (r *rowImpl) GetParsed(col string) (any, error) {
	raw, err := r.resolve(col)
	if err != nil {
		return nil, err
	}
	if isJSONNull(raw) {
		return nil, nil
	}
	// Decode with UseNumber so nested integers keep full precision (int64 does not fit a
	// float64): a json.Number preserves the exact wire text.
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("%w: column %q value %s cannot be parsed: %v", ErrTypeMismatch, col, raw, err)
	}
	return v, nil
}

func (r *rowImpl) GetRawJSON(col string) ([]byte, error) {
	raw, err := r.resolve(col)
	if err != nil {
		return nil, err
	}
	if isJSONNull(raw) {
		return nil, nil
	}
	return raw, nil
}

func isJSONNull(raw json.RawMessage) bool {
	if raw == nil {
		return true
	}
	s := strings.TrimSpace(string(raw))
	return s == "null" || s == ""
}

// assertNoV2QueryError returns a *QueryError if a v2 query response carries an
// in-band error frame.
//
// A query that fails after its response is committed, a downstream shard dropping
// out, a partial result, reports that inside the already-committed HTTP-200 body as
// a DataSetCompletion frame with HasErrors set, never as an HTTP status. Extracting
// only DataTable frames drops it, so the caller gets a normal (possibly partial,
// possibly empty) QueryResult and a failed query is indistinguishable from a
// successful one. This is the query-path analogue of assertNoV1ManagementError; the
// streaming path performs the same check at end-of-stream.
func assertNoV2QueryError(frames wire.QueryResponseV2, requestID string) error {
	for _, f := range frames {
		if f.FrameType != wire.FrameTypeDataSetCompletion {
			continue
		}
		if f.HasErrors == nil || !*f.HasErrors {
			continue
		}
		// The engine can flag HasErrors with an empty or missing OneApiErrors, so fall
		// back to a generic detail rather than treating a message-less frame as success.
		return inBandV2Error("query completed with errors: ", f.OneAPIErrors, requestID, true)
	}
	return nil
}

// inBandV2Error is the error of a DataSetCompletion frame with HasErrors, in a 200 answer. The message is
// the first envelope's that has one, the code the first's that has a code, the engine's verdict the first's.
//
// legacyCode says whether the first message's code also fills QueryError.Code, which Error() prints: the buffered path
// has always done so, the streaming path never did and its text stays as it was.
func inBandV2Error(prefix string, envs []wire.ErrorEnvelope, requestID string, legacyCode bool) *QueryError {
	message, messageCode, messaged := "unknown error", "", false
	var first *wire.ErrorDetail
	var code string
	for _, env := range envs {
		d := env.Error
		if d == nil {
			continue
		}
		if first == nil {
			first = d
		}
		if code == "" {
			code = d.Code
		}
		if !messaged && d.Message != "" {
			message, messageCode, messaged = d.Message, d.Code, true
		}
	}
	qe := &QueryError{StatusCode: http.StatusOK, Message: prefix + message, RequestID: requestID, origin: failure.Service}
	if legacyCode {
		qe.Code = messageCode
	}
	if first != nil {
		qe.errorCode = code
		qe.verdict = inBandVerdict(code, first.Permanent)
	}
	return qe
}

// inBandVerdict is the engine's verdict on a v2 in-band error, or nil when it gave none. @permanent is the
// verdict, as sent. With no flag, the code Throttled is not permanent: the engine is shedding load.
func inBandVerdict(code string, permanent *bool) *bool {
	if permanent == nil && code == "Throttled" {
		return new(false)
	}
	return permanent
}

// mgmtErrorSeverity is the highest Severity level in a v1 @QueryStatus row that
// counts as an error. The engine encodes Severity (Int) as 0=Critical, 1=Error,
// 2=Warning, 3=Info, 4=Verbose (verified against the engine), so Critical +
// Error (<= 1) are failures; Warning/Info/
// Verbose rows are not.
const mgmtErrorSeverity = 1

// assertNoV1ManagementError returns a *QueryError if a v1 management response
// carries an in-band error frame.
//
// A plain management command (.drop, .create, an RBAC-denied .add ... admins, a
// failing ingestion command) commits HTTP 200 and then runs lazily; on failure the
// engine reports it in-band as a @QueryStatus table with a Severity-error row inside
// the already-committed 200 body, not as an HTTP error. ExecuteMgmt would otherwise
// map that to an empty-but-successful result and swallow the failure. Only
// pre-execution failures (parse, missing database, bad dialect) come back non-2xx
// and are already caught by the HTTP-status path. The query-path analogue
// is assertNoV2QueryError.
func assertNoV1ManagementError(tables []ResultTable, requestID string) error {
	// Scan every @QueryStatus/QueryStatus table (normally one, but never rely on
	// order or count) for a Severity-level error row, accumulating descriptions.
	var messages []string
	for i := range tables {
		t := &tables[i]
		if t.TableName != "@QueryStatus" && t.TableName != "QueryStatus" {
			continue
		}
		severityIdx, descriptionIdx := -1, -1
		for j, c := range t.Columns {
			switch c.ColumnName {
			case "Severity":
				severityIdx = j
			case "StatusDescription":
				descriptionIdx = j
			}
		}
		if severityIdx == -1 {
			continue
		}
		for _, row := range t.Rows {
			if severityIdx >= len(row) || !isErrorSeverity(row[severityIdx]) {
				continue
			}
			description := ""
			if descriptionIdx >= 0 && descriptionIdx < len(row) {
				description = jsonStringValue(row[descriptionIdx])
			}
			if description == "" {
				description = "the management command reported an error"
			}
			messages = append(messages, description)
		}
	}
	if len(messages) == 0 {
		return nil
	}
	// StatusCode 200: an in-band failure, inside the committed answer, as the v2 error frame is surfaced.
	return &QueryError{
		StatusCode: http.StatusOK,
		Message:    strings.Join(messages, "; "),
		RequestID:  requestID,
		origin:     failure.Service,
	}
}

// isErrorSeverity reports whether a v1 Severity cell is at error level
// (Critical/Error, <= 1). Only a genuine JSON number or numeric string counts;
// null, "", booleans, and other non-numerics are NOT errors — otherwise a
// malformed or empty status cell would fabricate a Critical (0) failure.
func isErrorSeverity(raw json.RawMessage) bool {
	if isJSONNull(raw) {
		return false
	}
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return false
	}
	// A JSON string ("1"): unquote before parsing; a non-numeric string is not an error.
	if s[0] == '"' {
		var str string
		if err := json.Unmarshal(raw, &str); err != nil {
			return false
		}
		s = strings.TrimSpace(str)
		if s == "" {
			return false
		}
	}
	n, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return false // booleans, objects, non-numeric strings: not an error
	}
	return n <= mgmtErrorSeverity
}

// jsonStringValue decodes a JSON string cell to its unquoted value; a non-string
// cell falls back to its raw text (trimmed), and a null cell to "".
func jsonStringValue(raw json.RawMessage) string {
	if isJSONNull(raw) {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return strings.TrimSpace(string(raw))
}

// --- v1 TableOfContents enrichment ---

// TOC column names. The v1 TableOfContents is recognized by this signature and never by
// its table name: on the v1 wire every table is named positionally (Table_0, Table_1, ...),
// the TOC included.
const (
	tocColOrdinal    = "Ordinal"
	tocColKind       = "Kind"
	tocColName       = "Name"
	tocColID         = "Id"
	tocColPrettyName = "PrettyName"
)

// tocColumnNames is the column signature a v1 TableOfContents table must contain.
var tocColumnNames = [...]string{tocColOrdinal, tocColKind, tocColName, tocColID, tocColPrettyName}

// enrichV1TablesFromTOC applies a v1 TableOfContents to tables, in place.
//
// The management endpoint started emitting a TOC (plus @ExtendedProperties) whenever a
// response carries a named secondary result set, e.g. the `Failures` set of a failed
// `.ingest into table`. On the v1 wire data tables are named positionally, so the logical
// name of a named result set travels only in the TOC's PrettyName column. For every TOC row
// this backfills the target table's name from a non-empty PrettyName and records the TOC's
// Kind on the target, so `Failures` becomes reachable through GetTable and the TOC and
// @ExtendedProperties stay out of PrimaryResults. A response without a TOC (a clean command,
// or an engine that emits none) is left exactly as it arrived.
func enrichV1TablesFromTOC(tables []ResultTable) {
	tocIdx := findV1TOCIndex(tables)
	if tocIdx < 0 {
		return
	}
	toc := newTable(tables[tocIdx])
	for i := 0; i < toc.RowCount(); i++ {
		row := toc.Row(i)
		ordinal, ok := tocOrdinal(row)
		// Skip an unusable or out-of-range ordinal, and a TOC that lists itself: the
		// TOC's own kind is set below.
		if !ok || ordinal < 0 || ordinal >= len(tables) || ordinal == tocIdx {
			continue
		}
		target := &tables[ordinal]
		if pretty, err := row.GetString(tocColPrettyName); err == nil && pretty != nil && *pretty != "" {
			target.TableName = *pretty
		}
		if kind, err := row.GetString(tocColKind); err == nil && kind != nil && *kind != "" {
			target.TableKind = v1TOCKind(*kind)
		}
	}
	tables[tocIdx].TableKind = TableKindTableOfContents
}

// findV1TOCIndex returns the index of the last table whose columns carry the TOC signature,
// or -1. Scanning from the end is the last-position rule: a user table that coincidentally
// carries those five columns cannot displace the real TOC, which the gateway always writes
// last.
func findV1TOCIndex(tables []ResultTable) int {
	for i := len(tables) - 1; i >= 0; i-- {
		if isV1TOCSchema(tables[i].Columns) {
			return i
		}
	}
	return -1
}

// isV1TOCSchema reports whether cols *contains* the TOC column set, order-insensitively.
// Containment, not equality: a gateway adding a sixth column to the TOC is a
// non-breaking change on its side, and demanding equality turned that into a silent loss of
// name resolution — which is enough to restore the silent-success bug this feature closes.
// The last-position rule in findV1TOCIndex does the anti-collision work that exact equality
// was supposed to buy.
func isV1TOCSchema(cols []ResultColumn) bool {
	present := make(map[string]struct{}, len(cols))
	for _, c := range cols {
		present[c.ColumnName] = struct{}{}
	}
	for _, want := range tocColumnNames {
		if _, ok := present[want]; !ok {
			return false
		}
	}
	return true
}

// tocOrdinal reads a TOC row's Ordinal as a table index. A missing, null or non-numeric
// cell yields ok=false so the row is skipped rather than silently retargeted at table 0.
func tocOrdinal(row Row) (int, bool) {
	ordinal, err := row.GetLong(tocColOrdinal)
	if err != nil || ordinal == nil {
		return 0, false
	}
	return int(*ordinal), true
}

// v1TOCKind maps a TOC Kind onto the TableKind vocabulary the result model already resolves
// primaries with. A v1 TOC marks result tables "QueryResult" where the v2 DataTable frame for
// the same table carries "PrimaryResult"; mapping the two onto one value is what lets
// PrimaryResults() resolve an enriched v1 response by kind, exactly as it does for v2. Every
// other kind passes through unchanged and is therefore not a primary result.
func v1TOCKind(kind string) TableKind {
	if kind == string(TableKindQueryResult) {
		return TableKindPrimaryResult
	}
	return TableKind(kind)
}

// --- Table ---

// Table wraps a ResultTable with typed, schema-indexed row access.
type Table struct {
	raw    ResultTable
	schema *tableSchema
}

// newTable creates a Table from a raw ResultTable.
func newTable(raw ResultTable) *Table {
	return &Table{raw: raw, schema: newTableSchema(raw.Columns)}
}

// Name returns the table name.
func (t *Table) Name() string { return t.raw.TableName }

// Kind returns the v2 table kind (e.g. "PrimaryResult"), or "" for v1 (management) tables.
func (t *Table) Kind() TableKind { return t.raw.TableKind }

// TableID returns the v2 table ordinal and true, or (0, false) for v1 tables.
func (t *Table) TableID() (int, bool) {
	if t.raw.TableID == nil {
		return 0, false
	}
	return *t.raw.TableID, true
}

// RowCount returns the number of rows.
func (t *Table) RowCount() int { return len(t.raw.Rows) }

// ColumnNames returns the column names in schema order.
func (t *Table) ColumnNames() []string { return t.schema.columns }

// Row returns the Row at position i. Panics if i is out of range.
func (t *Table) Row(i int) Row {
	return &rowImpl{schema: t.schema, data: t.raw.Rows[i]}
}

// RowsWindow returns the rows in the window [offset, offset+limit),
// constructing Row wrappers only for that window. offset clamps to 0, the end clamps to
// RowCount(), and limit <= 0 yields an empty slice. Use this for paged access to large
// results instead of materializing every row.
func (t *Table) RowsWindow(offset, limit int) []Row {
	if limit <= 0 {
		return []Row{}
	}
	start := offset
	if start < 0 {
		start = 0
	}
	end := start + limit
	// end < start means start+limit overflew int; clamp to the row count in either case.
	if end < start || end > len(t.raw.Rows) {
		end = len(t.raw.Rows)
	}
	if start >= end {
		return []Row{}
	}
	out := make([]Row, 0, end-start)
	for i := start; i < end; i++ {
		out = append(out, &rowImpl{schema: t.schema, data: t.raw.Rows[i]})
	}
	return out
}

// MapRows applies fn to every row and returns the results as a slice.
func MapRows[T any](table *Table, fn func(Row) T) []T {
	out := make([]T, len(table.raw.Rows))
	for i, rawRow := range table.raw.Rows {
		out[i] = fn(&rowImpl{schema: table.schema, data: rawRow})
	}
	return out
}

// --- QueryResult enrichment methods ---

// metadataTableNames are the v2/v1 tables that are never primary results. Used only for the
// v1/mgmt fallback where the wire carries no TableKind; v2 primaries are found by kind.
//
// "@QueryStatus" is listed next to "QueryStatus": the engine emits the prefixed form on
// the v1 management endpoint, and a non-error status table (all rows Info/Verbose) passes
// the in-band error guard and would otherwise be handed back as a result.
var metadataTableNames = map[string]struct{}{
	"@ExtendedProperties":        {},
	"@QueryStatus":               {},
	"QueryCompletionInformation": {},
	"QueryStatus":                {},
	"TableOfContents":            {},
}

// PrimaryResults returns every primary-result table in ordinal order.
// A query with several tabular statements yields several primary results.
//
// Resolution:
//  1. Kind-based: all tables with TableKind == PrimaryResult, sorted ascending by TableId.
//  2. v1/mgmt fallback (no TableKind on the wire): all tables whose name is not a known
//     metadata table.
//  3. TOC fallback: the single table resolved via the TableOfContents / name / first-table
//     chain, for legacy responses that carry neither kind nor a clean table set.
//
// It does not fail; with no tables it returns nil.
func (r *QueryResult) PrimaryResults() []*Table {
	if len(r.Tables) == 0 {
		return nil
	}
	// 1. Kind-based.
	var byKind []ResultTable
	for _, tbl := range r.Tables {
		if tbl.TableKind == TableKindPrimaryResult {
			byKind = append(byKind, tbl)
		}
	}
	if len(byKind) > 0 {
		sort.SliceStable(byKind, func(i, j int) bool {
			return tableIDOrZero(byKind[i]) < tableIDOrZero(byKind[j])
		})
		return newTables(byKind)
	}
	// 2. Metadata-exclusion fallback (v1 mgmt: no TableKind tags).
	var nonMeta []ResultTable
	for _, tbl := range r.Tables {
		if tbl.TableKind != "" {
			continue
		}
		if _, isMeta := metadataTableNames[tbl.TableName]; isMeta {
			continue
		}
		nonMeta = append(nonMeta, tbl)
	}
	if len(nonMeta) > 0 {
		return newTables(nonMeta)
	}
	// 3. TOC / name / first-table fallback (single result).
	if raw := r.resolvePrimaryResultTable(); raw != nil {
		return []*Table{newTable(*raw)}
	}
	return nil
}

// PrimaryResult returns the first primary-result table, or nil when none exists.
// It does not fail; it equals PrimaryResults()[0].
func (r *QueryResult) PrimaryResult() *Table {
	results := r.PrimaryResults()
	if len(results) == 0 {
		return nil
	}
	return results[0]
}

// SingleResult returns the one primary-result table, or a *ResultShapeError when there is
// not exactly one primary result.
func (r *QueryResult) SingleResult() (*Table, error) {
	results := r.PrimaryResults()
	if len(results) != 1 {
		return nil, &ResultShapeError{Message: fmt.Sprintf("expected exactly one primary result, got %d", len(results))}
	}
	return results[0], nil
}

// SingleRow returns the single row of the single primary-result table, or a
// *ResultShapeError when there is not exactly one primary result with exactly one row.
func (r *QueryResult) SingleRow() (Row, error) {
	table, err := r.SingleResult()
	if err != nil {
		return nil, err
	}
	if table.RowCount() != 1 {
		return nil, &ResultShapeError{Message: fmt.Sprintf("expected exactly one row in the primary result, got %d", table.RowCount())}
	}
	return table.Row(0), nil
}

// Scalar returns the first column value of the single row of the single primary-result
// table (the natural Go value from GetObject), or a *ResultShapeError on a shape mismatch.
// Extra columns are allowed; the first column wins.
func (r *QueryResult) Scalar() (any, error) {
	row, err := r.SingleRow()
	if err != nil {
		return nil, err
	}
	cols := row.ColumnNames()
	if len(cols) == 0 {
		return nil, &ResultShapeError{Message: "primary result has no columns; cannot read a scalar value"}
	}
	return row.GetObject(cols[0])
}

// PrimaryResultRaw returns the raw ResultTable for the first primary result.
// Use PrimaryResult() for typed access; this is for callers that need the raw table.
func (r *QueryResult) PrimaryResultRaw() *ResultTable {
	t := r.PrimaryResult()
	if t == nil {
		return nil
	}
	return &t.raw
}

// tableIDOrZero returns the table's v2 ordinal, or 0 when unset.
func tableIDOrZero(t ResultTable) int {
	if t.TableID == nil {
		return 0
	}
	return *t.TableID
}

// newTables wraps a slice of raw tables as typed Tables.
func newTables(raws []ResultTable) []*Table {
	out := make([]*Table, len(raws))
	for i := range raws {
		out[i] = newTable(raws[i])
	}
	return out
}

// resolvePrimaryResultTable resolves a single primary result via TOC ordinal, then a table
// named "PrimaryResult", then the first table. Returns nil only when there are no tables.
func (r *QueryResult) resolvePrimaryResultTable() *ResultTable {
	if len(r.Tables) == 0 {
		return nil
	}
	// TOC resolution.
	for _, tbl := range r.Tables {
		cols := columnNamesOf(tbl.Columns)
		ordinalIdx := indexOfStr(cols, "Ordinal")
		kindIdx := indexOfStr(cols, "Kind")
		nameIdx := indexOfStr(cols, "Name")
		if ordinalIdx < 0 || kindIdx < 0 || nameIdx < 0 {
			continue
		}
		for _, row := range tbl.Rows {
			if nameIdx >= len(row) {
				continue
			}
			var name string
			if err := json.Unmarshal(row[nameIdx], &name); err != nil {
				continue
			}
			if name != "PrimaryResult" {
				continue
			}
			if ordinalIdx >= len(row) {
				continue
			}
			var ordinal int
			if err := json.Unmarshal(row[ordinalIdx], &ordinal); err != nil {
				continue
			}
			if ordinal >= 0 && ordinal < len(r.Tables) {
				return &r.Tables[ordinal]
			}
		}
	}
	// Name-match fallback.
	for i := range r.Tables {
		if r.Tables[i].TableName == "PrimaryResult" {
			return &r.Tables[i]
		}
	}
	// First-table fallback.
	return &r.Tables[0]
}

// GetTable returns the table with the given name, or an error if not found.
func (r *QueryResult) GetTable(name string) (*Table, error) {
	if raw := r.lookupTable(name); raw != nil {
		return newTable(*raw), nil
	}
	names := TableNames(r)
	return nil, fmt.Errorf("no table named %q in QueryResult (available: %s)", name, strings.Join(names, ", "))
}

// lookupTable returns the raw table with the given name, or nil when there is none.
// Names are the ones the caller sees, so a v1 result set renamed by the TOC
// is found under its logical name.
func (r *QueryResult) lookupTable(name string) *ResultTable {
	for i := range r.Tables {
		if r.Tables[i].TableName == name {
			return &r.Tables[i]
		}
	}
	return nil
}

// TableNames returns the names of all tables in the result.
func TableNames(r *QueryResult) []string {
	names := make([]string, len(r.Tables))
	for i, t := range r.Tables {
		names[i] = t.TableName
	}
	return names
}

// --- helpers ---

func columnNamesOf(cols []ResultColumn) []string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.ColumnName
	}
	return names
}

func indexOfStr(ss []string, s string) int {
	for i, v := range ss {
		if v == s {
			return i
		}
	}
	return -1
}

// parseTimespan parses a timespan string in the form [d.]hh:mm:ss[.fffffff].
// Examples: "00:00:01" → 1 s; "1.02:03:04" → 1 day 2h 3m 4s; "00:00:01.5" → 1.5 s.
func parseTimespan(s string) (time.Duration, error) {
	if s == "" {
		return 0, fmt.Errorf("empty timespan")
	}
	neg := false
	if s[0] == '-' {
		neg = true
		s = s[1:]
	}

	var days int64
	// Check for optional day component "d."
	if dotIdx := strings.Index(s, "."); dotIdx >= 0 {
		// Disambiguate: if there are two colons after the first dot it's "d.hh:mm:ss".
		// Specifically: if the part before the first dot looks like digits and there is
		// a colon after it, treat it as days.
		rest := s[dotIdx+1:]
		if strings.Count(rest, ":") == 2 {
			// Everything before dotIdx is the day count.
			dayStr := s[:dotIdx]
			for _, c := range dayStr {
				if c < '0' || c > '9' {
					return 0, fmt.Errorf("invalid day component %q", dayStr)
				}
			}
			d, err := strconv.ParseInt(dayStr, 10, 64)
			if err != nil {
				return 0, fmt.Errorf("parse days in timespan %q: %w", s, err)
			}
			days = d
			s = rest
		}
	}

	// Now parse hh:mm:ss[.fffffff]
	parts := strings.SplitN(s, ":", 3)
	if len(parts) != 3 {
		return 0, fmt.Errorf("timespan %q: expected hh:mm:ss", s)
	}
	hh, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse hours in %q: %w", s, err)
	}
	mm, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse minutes in %q: %w", s, err)
	}
	// Seconds may have fractional part.
	secStr := parts[2]
	var secs float64
	secs, err = strconv.ParseFloat(secStr, 64)
	if err != nil {
		return 0, fmt.Errorf("parse seconds in %q: %w", s, err)
	}

	total := time.Duration(days)*24*time.Hour +
		time.Duration(hh)*time.Hour +
		time.Duration(mm)*time.Minute +
		time.Duration(secs*float64(time.Second))

	if neg {
		total = -total
	}
	return total, nil
}

// parseISODuration parses a subset of ISO 8601 durations as used in KQL timespan literals.
// Supported forms: P[nD][T[nH][nM][n[.n]S]] where n is an integer or decimal.
// Examples: PT1H, P1DT2H30M, PT30S, P0D, PT0.5S, PT1H30M45.5S
func parseISODuration(s string) (time.Duration, error) {
	if s == "" {
		return 0, fmt.Errorf("empty duration string")
	}
	if s[0] != 'P' {
		return 0, fmt.Errorf("ISO 8601 duration must start with 'P', got %q", s)
	}
	rest := s[1:]
	var total time.Duration
	inTime := false

	for len(rest) > 0 {
		if rest[0] == 'T' {
			inTime = true
			rest = rest[1:]
			continue
		}
		// Consume digits (and optional decimal point).
		numEnd := 0
		for numEnd < len(rest) && (unicode.IsDigit(rune(rest[numEnd])) || rest[numEnd] == '.') {
			numEnd++
		}
		if numEnd == 0 || numEnd >= len(rest) {
			return 0, fmt.Errorf("unexpected character in ISO 8601 duration %q at position %q", s, rest)
		}
		numStr := rest[:numEnd]
		unit := rest[numEnd]
		rest = rest[numEnd+1:]

		val, err := strconv.ParseFloat(numStr, 64)
		if err != nil {
			return 0, fmt.Errorf("parse number %q in ISO 8601 duration: %w", numStr, err)
		}

		switch unit {
		case 'Y':
			return 0, fmt.Errorf("ISO 8601 duration unit 'Y' (years) is not supported; the engine never emits year-based durations")
		case 'M':
			if inTime {
				total += time.Duration(val * float64(time.Minute))
			} else {
				return 0, fmt.Errorf("ISO 8601 duration unit 'M' in date context (months) is not supported; the engine never emits month-based durations")
			}
		case 'W':
			return 0, fmt.Errorf("ISO 8601 duration unit 'W' (weeks) is not supported; the engine never emits week-based durations")
		case 'D':
			total += time.Duration(val * float64(24*time.Hour))
		case 'H':
			total += time.Duration(val * float64(time.Hour))
		case 'S':
			total += time.Duration(val * float64(time.Second))
		default:
			return 0, fmt.Errorf("unknown unit %q in ISO 8601 duration %q", string(unit), s)
		}
	}
	return total, nil
}
