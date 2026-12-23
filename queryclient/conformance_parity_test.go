package queryclient

// Conformance tests for the parity scenarios QUERY-10 (multiple result sets),
// QUERY-11 (single-result convenience), QUERY-12 (int64), and QUERY-13
// (request tracing). Each loads the shared fixture and asserts against manifest.json.

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
)

type parityManifest struct {
	Query map[string]parityScenario `json:"query"`
	// IngestRobustness enumerates the derived robustness corpus. Its entries are
	// ordinary `query.<scenario>` entries; the list is what every SDK loops over, so a new
	// variant is a fixture plus a manifest entry with no per-language code.
	IngestRobustness ingestRobustnessBlock `json:"ingestRobustness"`
}

type ingestRobustnessBlock struct {
	Scenarios []string `json:"scenarios"`
}

type parityScenario struct {
	Fixture            string           `json:"fixture"`
	PrimaryResultCount int              `json:"primaryResultCount"`
	PrimaryResults     []parityPrimary  `json:"primaryResults"`
	ExcludedMetadata   []string         `json:"excludedMetadataTables"`
	SingleResultThrows bool             `json:"singleResultThrows"`
	Scalar             *cellExpectation `json:"scalar"`
	SingleRowThrows    bool             `json:"singleRowThrows"`
	ScalarThrows       bool             `json:"scalarThrows"`
	RowCount           int              `json:"rowCount"`
	Column             string           `json:"column"`
	RowsWindow         []windowCase     `json:"rowsWindow"`
	Parsed             *parsedExp       `json:"parsed"`
	Int64              *struct {
		Column string `json:"column"`
		String string `json:"string"`
	} `json:"int64"`
	Reals []struct {
		Column string  `json:"column"`
		Value  float64 `json:"value"`
	} `json:"reals"`

	// The request a fixture is the recorded answer to, and the
	// management-outcome blocks. Types in conformance_ingest_command_test.go.
	Request       manifestRequest   `json:"request"`
	MgmtError     *mgmtOutcomeExp   `json:"mgmtError"`
	MgmtStatus    *mgmtOutcomeExp   `json:"mgmtStatus"`
	IngestCommand *ingestCommandExp `json:"ingestCommand"`
}

// manifestRequest is the request a scenario's fixture is the recorded response to.
type manifestRequest struct {
	Db  string `json:"db"`
	Csl string `json:"csl"`
}

type windowCase struct {
	Offset int   `json:"offset"`
	Limit  int   `json:"limit"`
	Idx    []int `json:"idx"`
}

type parsedExp struct {
	Column            string `json:"column"`
	NestedInt64Key    string `json:"nestedInt64Key"`
	NestedInt64String string `json:"nestedInt64String"`
	StringKey         string `json:"stringKey"`
	StringValue       string `json:"stringValue"`
	NullColumn        string `json:"nullColumn"`
}

type parityPrimary struct {
	TableName   string   `json:"tableName"`
	TableKind   string   `json:"tableKind"`
	TableID     int      `json:"tableId"`
	RowCount    int      `json:"rowCount"`
	ColumnNames []string `json:"columnNames"`
}

func loadParityManifest(t *testing.T, conformanceDir string) parityManifest {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(conformanceDir, "manifest.json"))
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	var m parityManifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	return m
}

// TestConformance_QUERY10_MultipleResults asserts that two PrimaryResult tables are
// exposed in ordinal order, metadata tables are excluded but reachable, and the singular
// primaryResult is the first.
func TestConformance_QUERY10_MultipleResults(t *testing.T) {
	dir := findConformanceDir(t)
	sc := loadParityManifest(t, dir).Query["v2_multi_result"]
	if sc.Fixture == "" {
		t.Fatal("manifest v2_multi_result missing")
	}
	c := mockClient(t, loadFixture(t, dir, sc.Fixture))
	result, err := c.ExecuteQuery(context.Background(), "db", "Events | take 2; Cities | count", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}

	got := result.PrimaryResults()
	if len(got) != sc.PrimaryResultCount {
		t.Fatalf("PrimaryResults length = %d, want %d", len(got), sc.PrimaryResultCount)
	}
	for i, exp := range sc.PrimaryResults {
		if id, _ := got[i].TableID(); id != exp.TableID {
			t.Errorf("primary[%d] TableID = %d, want %d (order wrong)", i, id, exp.TableID)
		}
		if string(got[i].Kind()) != exp.TableKind {
			t.Errorf("primary[%d] Kind = %q, want %q", i, got[i].Kind(), exp.TableKind)
		}
		if got[i].RowCount() != exp.RowCount {
			t.Errorf("primary[%d] RowCount = %d, want %d", i, got[i].RowCount(), exp.RowCount)
		}
	}
	// Singular primaryResult == first, never throws.
	if pr := result.PrimaryResult(); pr == nil || pr.RowCount() != sc.PrimaryResults[0].RowCount {
		t.Errorf("PrimaryResult() != first primary result")
	}
	// Metadata tables excluded from the primary view but reachable via GetTable.
	for _, name := range sc.ExcludedMetadata {
		for _, p := range got {
			if p.Name() == name {
				t.Errorf("metadata table %q leaked into primaryResults", name)
			}
		}
		if _, err := result.GetTable(name); err != nil {
			t.Errorf("metadata table %q not reachable via GetTable: %v", name, err)
		}
	}
	// singleResult() throws (more than one primary).
	if sc.SingleResultThrows {
		if _, err := result.SingleResult(); !isShapeError(err) {
			t.Errorf("SingleResult() error = %v, want *ResultShapeError", err)
		}
	}
}

// TestConformance_QUERY11_SingleResult asserts the single-result accessors across the scalar,
// two-row, and multi-result fixtures, and that the shape error is distinct from a
// transport/query error.
func TestConformance_QUERY11_SingleResult(t *testing.T) {
	dir := findConformanceDir(t)
	m := loadParityManifest(t, dir)

	// scalar fixture: scalar()/singleRow()/singleResult() all succeed.
	sc := m.Query["v2_scalar"]
	c := mockClient(t, loadFixture(t, dir, sc.Fixture))
	res, err := c.ExecuteQuery(context.Background(), "db", "Events | count", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery (scalar): %v", err)
	}
	val, err := res.Scalar()
	if err != nil {
		t.Fatalf("Scalar(): %v", err)
	}
	if sc.Scalar != nil {
		want := int64(sc.Scalar.Value.(float64))
		if got, ok := val.(int64); !ok || got != want {
			t.Errorf("Scalar() = %v (%T), want %d", val, val, want)
		}
	}
	if _, err := res.SingleRow(); err != nil {
		t.Errorf("SingleRow() on 1x1: unexpected error %v", err)
	}
	if _, err := res.SingleResult(); err != nil {
		t.Errorf("SingleResult() on single primary: unexpected error %v", err)
	}

	// two-row fixture: singleResult() ok, singleRow()/scalar() throw the shape error.
	tr := m.Query["v2_two_rows"]
	c2 := mockClient(t, loadFixture(t, dir, tr.Fixture))
	res2, err := c2.ExecuteQuery(context.Background(), "db", "Events | take 2", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery (two rows): %v", err)
	}
	if _, err := res2.SingleResult(); err != nil {
		t.Errorf("SingleResult() on single primary (2 rows): unexpected error %v", err)
	}
	if _, err := res2.SingleRow(); !isShapeError(err) {
		t.Errorf("SingleRow() on 2-row result: error = %v, want *ResultShapeError", err)
	}
	if _, err := res2.Scalar(); !isShapeError(err) {
		t.Errorf("Scalar() on 2-row result: error = %v, want *ResultShapeError", err)
	}

	// primaryResult / primaryResults never throw regardless of shape.
	if res2.PrimaryResult() == nil {
		t.Error("PrimaryResult() should not be nil for a valid single result")
	}
}

// isShapeError reports whether err is a *ResultShapeError and NOT a *QueryError.
func isShapeError(err error) bool {
	var shape *ResultShapeError
	var query *QueryError
	return errors.As(err, &shape) && !errors.As(err, &query)
}

// TestConformance_QUERY12_Int64 asserts that long max round-trips exactly.
func TestConformance_QUERY12_Int64(t *testing.T) {
	dir := findConformanceDir(t)
	sc := loadParityManifest(t, dir).Query["v2_int64"]
	if sc.Int64 == nil {
		t.Fatal("manifest v2_int64.int64 missing")
	}
	want, err := strconv.ParseInt(sc.Int64.String, 10, 64)
	if err != nil {
		t.Fatalf("parse expected int64: %v", err)
	}
	c := mockClient(t, loadFixture(t, dir, sc.Fixture))
	res, err := c.ExecuteQuery(context.Background(), "db", "print Value = 9223372036854775807", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	row, err := res.SingleRow()
	if err != nil {
		t.Fatalf("SingleRow(): %v", err)
	}
	got, err := row.GetLong("Value")
	if err != nil {
		t.Fatalf("GetLong: %v", err)
	}
	if got == nil || *got != want {
		t.Fatalf("GetLong = %v, want %d (int64 precision lost)", got, want)
	}
}

// TestConformance_QUERY20_HighPrecisionReal asserts the converse of QUERY-12: high-precision
// real literals (>15 chars) parse as plain float64 — never promoted to an integer type, never
// a parse failure — while an out-of-safe-range int64 in the same row round-trips exactly.
func TestConformance_QUERY20_HighPrecisionReal(t *testing.T) {
	dir := findConformanceDir(t)
	sc := loadParityManifest(t, dir).Query["v2_high_precision_real"]
	if sc.Fixture == "" || sc.Int64 == nil || len(sc.Reals) == 0 {
		t.Fatal("manifest v2_high_precision_real missing or incomplete")
	}
	c := mockClient(t, loadFixture(t, dir, sc.Fixture))
	res, err := c.ExecuteQuery(context.Background(), "db", "print AvgUrlSize = 469.14923754578723, CompressionRatio = 7.058122284544224, NegRatio = -469.14923754578723, EventCount = 9223372036854775807", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	row, err := res.SingleRow()
	if err != nil {
		t.Fatalf("SingleRow(): %v", err)
	}
	for _, real := range sc.Reals {
		got, err := row.GetDouble(real.Column)
		if err != nil {
			t.Fatalf("GetDouble(%s): %v", real.Column, err)
		}
		if got == nil || *got != real.Value {
			t.Errorf("GetDouble(%s) = %v, want %v", real.Column, got, real.Value)
		}
	}
	want, err := strconv.ParseInt(sc.Int64.String, 10, 64)
	if err != nil {
		t.Fatalf("parse expected int64: %v", err)
	}
	got, err := row.GetLong(sc.Int64.Column)
	if err != nil {
		t.Fatalf("GetLong(%s): %v", sc.Int64.Column, err)
	}
	if got == nil || *got != want {
		t.Fatalf("GetLong(%s) = %v, want %d (int64 precision lost)", sc.Int64.Column, got, want)
	}
}

// TestConformance_QUERY13_Tracing asserts that a call with no caller-supplied id
// sends x-client-request-id in the EBGO.<op>;<uuid> form, and sends x-ms-app/x-ms-user when client details are supplied.
func TestConformance_QUERY13_Tracing(t *testing.T) {
	dir := findConformanceDir(t)
	fixture := loadFixture(t, dir, "fixtures/query/v2_scalar.json")

	reqIDRe := regexp.MustCompile(`^EB[A-Z]{2}\.(query|mgmt|ingest);`)

	t.Run("query", func(t *testing.T) {
		c, cap := mockClientCapturing(t, fixture, WithClientDetails(ClientDetails{App: "studio", User: "jdoe"}))
		if _, err := c.ExecuteQuery(context.Background(), "db", "Events | count", nil); err != nil {
			t.Fatalf("ExecuteQuery: %v", err)
		}
		h := cap.requests[0].Header
		if id := h.Get("x-client-request-id"); !reqIDRe.MatchString(id) || id[:5] != "EBGO." {
			t.Errorf("x-client-request-id = %q, want ^EBGO.query;<uuid>", id)
		}
		if h.Get("x-ms-app") != "studio" || h.Get("x-ms-user") != "jdoe" {
			t.Errorf("app and user = (%q,%q), want studio and jdoe", h.Get("x-ms-app"), h.Get("x-ms-user"))
		}
	})

	// A call that sets every property still gets the client's app and user: nothing per call reaches them.
	t.Run("call properties leave app and user alone", func(t *testing.T) {
		c, cap := mockClientCapturing(t, fixture, WithClientDetails(ClientDetails{App: "studio", User: "jdoe"}))
		props := (&ClientRequestProperties{ClientRequestID: "caller-1", Dialect: "Pgsql"}).
			SetOption("notruncation", true).SetParameter("n", 1)
		if _, err := c.ExecuteQuery(context.Background(), "db", "Events | count", props); err != nil {
			t.Fatalf("ExecuteQuery: %v", err)
		}
		h := cap.requests[0].Header
		if h.Get("x-ms-app") != "studio" || h.Get("x-ms-user") != "jdoe" {
			t.Errorf("app and user = (%q,%q), want the client's studio and jdoe", h.Get("x-ms-app"), h.Get("x-ms-user"))
		}
	})

	t.Run("mgmt", func(t *testing.T) {
		// mgmt returns a v1 Tables response; use the v1 fixture so the parse succeeds.
		c, cap := mockClientCapturing(t, loadFixture(t, dir, "fixtures/query/v1_mgmt_show_tables.json"))
		if _, err := c.ExecuteMgmt(context.Background(), "db", ".show tables", nil); err != nil {
			t.Fatalf("ExecuteMgmt: %v", err)
		}
		if id := cap.requests[0].Header.Get("x-client-request-id"); id[:9] != "EBGO.mgmt" {
			t.Errorf("x-client-request-id = %q, want EBGO.mgmt; prefix", id)
		}
	})

	// A caller-supplied id replaces the generated one verbatim, on both endpoints.
	t.Run("caller override", func(t *testing.T) {
		c, cap := mockClientCapturing(t, fixture)
		if _, err := c.ExecuteQuery(context.Background(), "db", "Events | count", &ClientRequestProperties{ClientRequestID: "caller-owned;1"}); err != nil {
			t.Fatalf("ExecuteQuery: %v", err)
		}
		h := cap.requests[0].Header
		if got := h.Get("x-client-request-id"); got != "caller-owned;1" {
			t.Errorf("x-client-request-id = %q, want the caller's id verbatim", got)
		}
		if got := h.Get("x-client-request-id"); got != "caller-owned;1" {
			t.Errorf("x-client-request-id alias = %q, want the caller's id", got)
		}
	})

	// The streaming endpoint must honour the override too, not just query and mgmt.
	t.Run("caller override on streaming", func(t *testing.T) {
		c, cap := mockClientCapturing(t, fixture)
		if _, err := c.ExecuteQueryStreaming(context.Background(), "db", "Events | count", &ClientRequestProperties{ClientRequestID: "caller-owned;stream"}); err != nil {
			t.Fatalf("ExecuteQueryStreaming: %v", err)
		}
		if got := cap.requests[0].Header.Get("x-client-request-id"); got != "caller-owned;stream" {
			t.Errorf("x-client-request-id = %q, want the caller's id verbatim", got)
		}
	})

	// A blank (empty or whitespace-only) override is not an override: it falls back to the
	// generated id rather than sending an unusable header, so no request goes out uncorrelatable.
	t.Run("blank override falls back", func(t *testing.T) {
		for _, blank := range []string{"", "   ", "\t\n"} {
			c, cap := mockClientCapturing(t, fixture)
			if _, err := c.ExecuteQuery(context.Background(), "db", "Events | count", &ClientRequestProperties{ClientRequestID: blank}); err != nil {
				t.Fatalf("ExecuteQuery(%q): %v", blank, err)
			}
			id := cap.requests[0].Header.Get("x-client-request-id")
			if !reqIDRe.MatchString(id) || id[:5] != "EBGO." {
				t.Errorf("blank override %q => %q, want a generated EBGO.query;<uuid>", blank, id)
			}
		}
	})
}

// TestConformance_QUERY14_Dialect asserts that Dialect sends a top-level `dialect`
// body field and no dialect under properties.Options; no option => no dialect field.
func TestConformance_QUERY14_Dialect(t *testing.T) {
	dir := findConformanceDir(t)
	fixture := loadFixture(t, dir, "fixtures/query/v2_scalar.json")

	type body struct {
		Dialect    *string `json:"dialect"`
		Properties *struct {
			Options map[string]json.RawMessage `json:"Options"`
		} `json:"properties"`
	}

	// With dialect set.
	c, cap := mockClientCapturing(t, fixture)
	if _, err := c.ExecuteQuery(context.Background(), "db", "T | take 1", &ClientRequestProperties{Dialect: "Pgsql"}); err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	var withD body
	if err := json.Unmarshal(cap.bodies[0], &withD); err != nil {
		t.Fatalf("unmarshal body: %v (%s)", err, cap.bodies[0])
	}
	if withD.Dialect == nil || *withD.Dialect != "Pgsql" {
		t.Errorf("top-level dialect = %v, want \"Pgsql\"", withD.Dialect)
	}
	if withD.Properties != nil {
		if _, ok := withD.Properties.Options["dialect"]; ok {
			t.Errorf("dialect must not appear under properties.Options")
		}
	}

	// Without dialect: no field at all.
	c2, cap2 := mockClientCapturing(t, fixture)
	if _, err := c2.ExecuteQuery(context.Background(), "db", "T | take 1", nil); err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	var noD body
	if err := json.Unmarshal(cap2.bodies[0], &noD); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	if noD.Dialect != nil {
		t.Errorf("no dialect option => body should have no dialect field, got %q", *noD.Dialect)
	}
}

// The dialect goes with a query on every call that takes one, and with no management command.
func TestConformance_QUERY14_DialectOnEveryQueryCall(t *testing.T) {
	dir := findConformanceDir(t)
	fixture := loadFixture(t, dir, "fixtures/query/v2_scalar.json")
	props := &ClientRequestProperties{Dialect: "Pgsql"}
	sentDialect := func(t *testing.T, cap *capturingRoundTripper) *string {
		t.Helper()
		var b struct {
			Dialect *string `json:"dialect"`
		}
		if err := json.Unmarshal(cap.bodies[0], &b); err != nil {
			t.Fatalf("unmarshal body: %v (%s)", err, cap.bodies[0])
		}
		return b.Dialect
	}

	c, cap := mockClientCapturing(t, fixture)
	res, err := c.ExecuteQueryStreaming(context.Background(), "db", "T | take 1", props)
	if err != nil {
		t.Fatalf("ExecuteQueryStreaming: %v", err)
	}
	_ = res.Close()
	if d := sentDialect(t, cap); d == nil || *d != "Pgsql" {
		t.Errorf("streaming dialect = %v, want Pgsql", d)
	}

	c, cap = mockClientCapturing(t, fixture)
	if _, err := c.ExecuteReadOnly(context.Background(), "db", "T | take 1", props); err != nil {
		t.Fatalf("ExecuteReadOnly query: %v", err)
	}
	if d := sentDialect(t, cap); d == nil || *d != "Pgsql" {
		t.Errorf("read-only query dialect = %v, want Pgsql", d)
	}

	c, cap = mockClientCapturing(t, []byte("{}"))
	if _, err := c.ExecuteReadOnly(context.Background(), "db", ".show tables", props); err != nil {
		t.Fatalf("ExecuteReadOnly mgmt: %v", err)
	}
	if d := sentDialect(t, cap); d != nil {
		t.Errorf("read-only management dialect = %q, want none", *d)
	}
}

// TestConformance_QUERY15_Windowed asserts that RowsWindow returns the clamped window.
func TestConformance_QUERY15_Windowed(t *testing.T) {
	dir := findConformanceDir(t)
	sc := loadParityManifest(t, dir).Query["v2_windowed"]
	c := mockClient(t, loadFixture(t, dir, sc.Fixture))
	res, err := c.ExecuteQuery(context.Background(), "db", "range Idx from 0 to 4 step 1", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	table := res.PrimaryResult()
	if table.RowCount() != sc.RowCount {
		t.Fatalf("RowCount = %d, want %d", table.RowCount(), sc.RowCount)
	}
	for _, w := range sc.RowsWindow {
		rows := table.RowsWindow(w.Offset, w.Limit)
		if len(rows) != len(w.Idx) {
			t.Errorf("RowsWindow(%d,%d) len = %d, want %d", w.Offset, w.Limit, len(rows), len(w.Idx))
			continue
		}
		for i, row := range rows {
			got, _ := row.GetLong(sc.Column)
			if got == nil || int(*got) != w.Idx[i] {
				t.Errorf("RowsWindow(%d,%d)[%d] %s = %v, want %d", w.Offset, w.Limit, i, sc.Column, got, w.Idx[i])
			}
		}
	}
}

// TestConformance_QUERY16_Parsed asserts that GetParsed keeps structure + int64; GetObject
// stringifies; a null cell returns nil.
func TestConformance_QUERY16_Parsed(t *testing.T) {
	dir := findConformanceDir(t)
	sc := loadParityManifest(t, dir).Query["v2_parsed"]
	if sc.Parsed == nil {
		t.Fatal("manifest v2_parsed.parsed missing")
	}
	c := mockClient(t, loadFixture(t, dir, sc.Fixture))
	res, err := c.ExecuteQuery(context.Background(), "db", "print Meta = dynamic(...)", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	row, err := res.SingleRow()
	if err != nil {
		t.Fatalf("SingleRow: %v", err)
	}

	parsed, err := row.GetParsed(sc.Parsed.Column)
	if err != nil {
		t.Fatalf("GetParsed: %v", err)
	}
	obj, ok := parsed.(map[string]any)
	if !ok {
		t.Fatalf("GetParsed returned %T, want map[string]any", parsed)
	}
	// Nested int64 preserved exactly (json.Number keeps the wire text).
	num, ok := obj[sc.Parsed.NestedInt64Key].(json.Number)
	if !ok || num.String() != sc.Parsed.NestedInt64String {
		t.Errorf("parsed[%q] = %v (%T), want json.Number %s", sc.Parsed.NestedInt64Key, obj[sc.Parsed.NestedInt64Key], obj[sc.Parsed.NestedInt64Key], sc.Parsed.NestedInt64String)
	}
	if s, _ := obj[sc.Parsed.StringKey].(string); s != sc.Parsed.StringValue {
		t.Errorf("parsed[%q] = %v, want %q", sc.Parsed.StringKey, obj[sc.Parsed.StringKey], sc.Parsed.StringValue)
	}

	// A null dynamic cell returns nil.
	nullParsed, err := row.GetParsed(sc.Parsed.NullColumn)
	if err != nil {
		t.Fatalf("GetParsed(null): %v", err)
	}
	if nullParsed != nil {
		t.Errorf("GetParsed(null column) = %v, want nil", nullParsed)
	}

	// GetObject stringifies the structured value (distinct from GetParsed).
	objStr, err := row.GetObject(sc.Parsed.Column)
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	if _, isStr := objStr.(string); !isStr {
		t.Errorf("GetObject on a dynamic value = %T, want string (JSON form)", objStr)
	}
}

// TestConformance_QUERY17_Duration asserts that GetDuration returns the manifest totalMillis
// for a timespan column (reusing the v2_primary_result Latency column).
func TestConformance_QUERY17_Duration(t *testing.T) {
	dir := findConformanceDir(t)
	fixture := loadFixture(t, dir, "fixtures/query/v2_primary_result.json")
	c := mockClient(t, fixture)
	res, err := c.ExecuteQuery(context.Background(), "db", "Events | take 2", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	table := res.PrimaryResult()
	// Row 0 Latency "00:00:01" => 1000ms; row 1 "1.02:03:04" => 93784000ms.
	want := []int64{1000, 93784000}
	for i, w := range want {
		d, err := table.Row(i).GetDuration("Latency")
		if err != nil {
			t.Fatalf("GetDuration row %d: %v", i, err)
		}
		if d == nil || d.Milliseconds() != w {
			t.Errorf("GetDuration row %d = %v, want %d ms", i, d, w)
		}
	}
}
