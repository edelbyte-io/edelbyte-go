package queryclient

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// helpers

// deref returns *p, failing the test when p is nil (a null cell where a value is expected).
func deref[T any](t *testing.T, p *T) T {
	t.Helper()
	if p == nil {
		t.Fatal("got nil, want a value")
	}
	return *p
}

func makeTable(name string, cols []string, rows [][]json.RawMessage) ResultTable {
	columns := make([]ResultColumn, len(cols))
	for i, c := range cols {
		columns[i] = ResultColumn{ColumnName: c}
	}
	return ResultTable{TableName: name, Columns: columns, Rows: rows}
}

func raw(v string) json.RawMessage { return json.RawMessage(v) }

// ---- parseISODuration ----

func TestParseISODuration(t *testing.T) {
	tests := []struct {
		input string
		want  time.Duration
	}{
		{"PT1H", time.Hour},
		{"PT30M", 30 * time.Minute},
		{"PT45S", 45 * time.Second},
		{"P1DT2H", 26 * time.Hour},
		{"PT1H30M", 90 * time.Minute},
		{"PT0S", 0},
		{"P0D", 0},
		{"PT1H30M45S", time.Hour + 30*time.Minute + 45*time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			got, err := parseISODuration(tc.input)
			if err != nil {
				t.Fatalf("parseISODuration(%q) error: %v", tc.input, err)
			}
			if got != tc.want {
				t.Fatalf("parseISODuration(%q) = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}

func TestParseISODuration_Errors(t *testing.T) {
	tests := []string{"", "1H", "PTX"}
	for _, tc := range tests {
		_, err := parseISODuration(tc)
		if err == nil {
			t.Fatalf("parseISODuration(%q) should return error", tc)
		}
	}
}

// ---- rowImpl typed accessors ----

func TestRow_GetString(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"s"}, [][]json.RawMessage{{raw(`"hello"`)}}))
	row := tbl.Row(0)
	got, err := row.GetString("s")
	if err != nil {
		t.Fatalf("GetString error: %v", err)
	}
	if v := deref(t, got); v != "hello" {
		t.Fatalf("got %q, want hello", v)
	}
}

// A null cell, and a row shorter than its column list, give nil from every typed getter, never a
// default; a real zero value gives a pointer to that value (QUERY-3).
func TestRow_TypedGettersReturnNilForNull(t *testing.T) {
	getters := map[string]func(Row, string) (bool, error){
		"GetString":   func(r Row, c string) (bool, error) { v, err := r.GetString(c); return v == nil, err },
		"GetLong":     func(r Row, c string) (bool, error) { v, err := r.GetLong(c); return v == nil, err },
		"GetDouble":   func(r Row, c string) (bool, error) { v, err := r.GetDouble(c); return v == nil, err },
		"GetBool":     func(r Row, c string) (bool, error) { v, err := r.GetBool(c); return v == nil, err },
		"GetInstant":  func(r Row, c string) (bool, error) { v, err := r.GetInstant(c); return v == nil, err },
		"GetDuration": func(r Row, c string) (bool, error) { v, err := r.GetDuration(c); return v == nil, err },
	}
	nullRow := newTable(makeTable("t", []string{"c"}, [][]json.RawMessage{{raw("null")}})).Row(0)
	shortRow := newTable(makeTable("t", []string{"a", "c"}, [][]json.RawMessage{{raw("1")}})).Row(0)
	for name, get := range getters {
		for label, row := range map[string]Row{"null cell": nullRow, "short row": shortRow} {
			isNil, err := get(row, "c")
			if err != nil || !isNil {
				t.Errorf("%s on a %s: nil=%v err=%v, want nil=true err=nil", name, label, isNil, err)
			}
		}
	}

	zero := newTable(makeTable("t", []string{"s", "n", "f", "b", "d"},
		[][]json.RawMessage{{raw(`""`), raw("0"), raw("0"), raw("false"), raw(`"00:00:00"`)}})).Row(0)
	if v, err := zero.GetString("s"); err != nil || deref(t, v) != "" {
		t.Errorf("GetString on empty string = (%v, %v), want a pointer to \"\"", v, err)
	}
	if v, err := zero.GetLong("n"); err != nil || deref(t, v) != 0 {
		t.Errorf("GetLong on 0 = (%v, %v), want a pointer to 0", v, err)
	}
	if v, err := zero.GetDouble("f"); err != nil || deref(t, v) != 0 {
		t.Errorf("GetDouble on 0 = (%v, %v), want a pointer to 0", v, err)
	}
	if v, err := zero.GetBool("b"); err != nil || deref(t, v) {
		t.Errorf("GetBool on false = (%v, %v), want a pointer to false", v, err)
	}
	if v, err := zero.GetDuration("d"); err != nil || deref(t, v) != 0 {
		t.Errorf("GetDuration on 00:00:00 = (%v, %v), want a pointer to 0", v, err)
	}
}

func TestRow_GetLong(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"n"}, [][]json.RawMessage{{raw("42")}}))
	got, err := tbl.Row(0).GetLong("n")
	if err != nil {
		t.Fatalf("GetLong error: %v", err)
	}
	if v := deref(t, got); v != 42 {
		t.Fatalf("got %d, want 42", v)
	}
}

func TestRow_GetLong_TypeError(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"n"}, [][]json.RawMessage{{raw(`"not a number"`)}}))
	_, err := tbl.Row(0).GetLong("n")
	if err == nil {
		t.Fatal("expected type error, got nil")
	}
	if !errors.Is(err, ErrTypeMismatch) {
		t.Fatalf("expected ErrTypeMismatch, got %v", err)
	}
}

func TestRow_GetDouble(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"f"}, [][]json.RawMessage{{raw("3.14")}}))
	got, err := tbl.Row(0).GetDouble("f")
	if err != nil {
		t.Fatalf("GetDouble error: %v", err)
	}
	if v := deref(t, got); v != 3.14 {
		t.Fatalf("got %f, want 3.14", v)
	}
}

func TestRow_GetBool(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"b"}, [][]json.RawMessage{{raw("true")}}))
	got, err := tbl.Row(0).GetBool("b")
	if err != nil {
		t.Fatalf("GetBool error: %v", err)
	}
	if !deref(t, got) {
		t.Fatal("expected true, got false")
	}
}

func TestRow_GetInstant(t *testing.T) {
	ts := "2026-06-02T10:00:00Z"
	tbl := newTable(makeTable("t", []string{"ts"}, [][]json.RawMessage{{raw(`"` + ts + `"`)}}))
	got, err := tbl.Row(0).GetInstant("ts")
	if err != nil {
		t.Fatalf("GetInstant error: %v", err)
	}
	want, _ := time.Parse(time.RFC3339, ts)
	if v := deref(t, got); !v.Equal(want) {
		t.Fatalf("got %v, want %v", v, want)
	}
}

func TestRow_GetDuration(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"d"}, [][]json.RawMessage{{raw(`"PT1H30M"`)}}))
	got, err := tbl.Row(0).GetDuration("d")
	if err != nil {
		t.Fatalf("GetDuration error: %v", err)
	}
	want := 90 * time.Minute
	if v := deref(t, got); v != want {
		t.Fatalf("got %v, want %v", v, want)
	}
}

func TestRow_IsNull(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"a", "b"}, [][]json.RawMessage{{raw("null"), raw(`"hello"`)}}))
	row := tbl.Row(0)

	isNull, err := row.IsNull("a")
	if err != nil {
		t.Fatalf("IsNull('a') error: %v", err)
	}
	if !isNull {
		t.Fatal("expected IsNull('a') = true")
	}

	isNull, err = row.IsNull("b")
	if err != nil {
		t.Fatalf("IsNull('b') error: %v", err)
	}
	if isNull {
		t.Fatal("expected IsNull('b') = false")
	}
}

func TestRow_ColumnNotFound(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"x"}, [][]json.RawMessage{{raw("1")}}))
	_, err := tbl.Row(0).GetString("missing")
	if err == nil {
		t.Fatal("expected error for missing column")
	}
	if !errors.Is(err, ErrColumnNotFound) {
		t.Fatalf("expected ErrColumnNotFound, got %v", err)
	}
}

func TestRow_ColumnNames(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"a", "b", "c"}, [][]json.RawMessage{{raw("1"), raw("2"), raw("3")}}))
	names := tbl.Row(0).ColumnNames()
	if len(names) != 3 || names[0] != "a" || names[1] != "b" || names[2] != "c" {
		t.Fatalf("ColumnNames: got %v, want [a b c]", names)
	}
}

func TestRow_GetObject(t *testing.T) {
	tests := []struct {
		raw  string
		want any
	}{
		{`"hello"`, "hello"},
		{`42`, int64(42)},
		{`3.14`, 3.14},
		{`true`, true},
		{`false`, false},
		{`null`, nil},
	}
	for _, tc := range tests {
		tbl := newTable(makeTable("t", []string{"v"}, [][]json.RawMessage{{json.RawMessage(tc.raw)}}))
		got, err := tbl.Row(0).GetObject("v")
		if err != nil {
			t.Fatalf("GetObject(%q) error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("GetObject(%q) = %v (%T), want %v (%T)", tc.raw, got, got, tc.want, tc.want)
		}
	}
}

func TestRow_GetRawJSON(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"j"}, [][]json.RawMessage{{raw(`{"a":1}`)}}))
	got, err := tbl.Row(0).GetRawJSON("j")
	if err != nil {
		t.Fatalf("GetRawJSON error: %v", err)
	}
	if string(got) != `{"a":1}` {
		t.Fatalf("got %q, want {\"a\":1}", got)
	}
}

func TestRow_GetRawJSON_Null(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"j"}, [][]json.RawMessage{{raw("null")}}))
	got, err := tbl.Row(0).GetRawJSON("j")
	if err != nil {
		t.Fatalf("GetRawJSON null error: %v", err)
	}
	if got != nil {
		t.Fatalf("expected nil for null column, got %q", got)
	}
}

// ---- Table ----

func TestTable_Name_And_RowCount(t *testing.T) {
	tbl := newTable(makeTable("MyTable", []string{"a"}, [][]json.RawMessage{{raw("1")}, {raw("2")}}))
	if tbl.Name() != "MyTable" {
		t.Fatalf("Name: got %q, want MyTable", tbl.Name())
	}
	if tbl.RowCount() != 2 {
		t.Fatalf("RowCount: got %d, want 2", tbl.RowCount())
	}
}

func TestMapRows(t *testing.T) {
	tbl := newTable(makeTable("t", []string{"v"}, [][]json.RawMessage{{raw("1")}, {raw("2")}, {raw("3")}}))
	results := MapRows(tbl, func(r Row) int64 {
		v, _ := r.GetLong("v")
		return *v
	})
	if len(results) != 3 || results[0] != 1 || results[1] != 2 || results[2] != 3 {
		t.Fatalf("MapRows: got %v, want [1 2 3]", results)
	}
}

// ---- QueryResult.PrimaryResult / PrimaryResults (kind-aware) ----

// withKind returns a copy of t tagged with the given v2 TableKind.
func withKind(t ResultTable, kind TableKind) ResultTable {
	t.TableKind = kind
	return t
}

func TestPrimaryResult_ByKind(t *testing.T) {
	// Realistic v2 response: every DataTable carries a TableKind. The primary is resolved
	// by kind, not by TableName string or the TOC.
	qs := withKind(makeTable("Table_0", []string{"col"}, [][]json.RawMessage{{raw(`"status"`)}}), TableKindQueryStatus)
	primary := withKind(makeTable("Table_1", []string{"result"}, [][]json.RawMessage{{raw(`"data"`)}}), TableKindPrimaryResult)
	toc := withKind(makeTable("TableOfContents", []string{"Ordinal", "Kind", "Name"}, [][]json.RawMessage{
		{raw("0"), raw(`"QueryStatus"`), raw(`"QueryStatus"`)},
		{raw("1"), raw(`"QueryResult"`), raw(`"PrimaryResult"`)},
	}), TableKindTableOfContents)

	r := &QueryResult{Tables: []ResultTable{qs, primary, toc}}
	got := r.PrimaryResult()
	if got == nil {
		t.Fatal("PrimaryResult (by kind) returned nil")
	}
	if got.Name() != primary.TableName {
		t.Fatalf("PrimaryResult (by kind) name = %q, want %q", got.Name(), primary.TableName)
	}
	if results := r.PrimaryResults(); len(results) != 1 {
		t.Fatalf("PrimaryResults length = %d, want 1", len(results))
	}
}

func TestPrimaryResults_MultipleOrdinalOrder(t *testing.T) {
	// Two PrimaryResult tables; TableId decides order regardless of slice order.
	id := func(n int) *int { return &n }
	second := makeTable("PrimaryResult", []string{"b"}, [][]json.RawMessage{{raw("2")}})
	second.TableKind, second.TableID = TableKindPrimaryResult, id(2)
	first := makeTable("PrimaryResult", []string{"a"}, [][]json.RawMessage{{raw("1")}})
	first.TableKind, first.TableID = TableKindPrimaryResult, id(1)
	meta := withKind(makeTable("QueryCompletionInformation", []string{"x"}, [][]json.RawMessage{{raw("0")}}), TableKindQueryCompletionInformation)

	// Slice order deliberately reversed vs. TableId.
	r := &QueryResult{Tables: []ResultTable{second, meta, first}}
	results := r.PrimaryResults()
	if len(results) != 2 {
		t.Fatalf("PrimaryResults length = %d, want 2", len(results))
	}
	if results[0].ColumnNames()[0] != "a" || results[1].ColumnNames()[0] != "b" {
		t.Fatalf("PrimaryResults not in TableId order: got first col %q then %q", results[0].ColumnNames()[0], results[1].ColumnNames()[0])
	}
	// Metadata table excluded from the primary view but reachable by name.
	if _, err := r.GetTable("QueryCompletionInformation"); err != nil {
		t.Fatalf("metadata table should remain reachable via GetTable: %v", err)
	}
}

func TestQueryResult_GetTable(t *testing.T) {
	r := &QueryResult{Tables: []ResultTable{
		makeTable("A", []string{"x"}, nil),
		makeTable("B", []string{"y"}, nil),
	}}
	tbl, err := r.GetTable("B")
	if err != nil {
		t.Fatalf("GetTable error: %v", err)
	}
	if tbl.Name() != "B" {
		t.Fatalf("got %q, want B", tbl.Name())
	}
}

func TestQueryResult_GetTable_NotFound(t *testing.T) {
	r := &QueryResult{Tables: []ResultTable{makeTable("A", nil, nil)}}
	_, err := r.GetTable("Z")
	if err == nil {
		t.Fatal("expected error for missing table")
	}
}

func TestTableNames(t *testing.T) {
	r := &QueryResult{Tables: []ResultTable{
		makeTable("X", nil, nil),
		makeTable("Y", nil, nil),
	}}
	names := TableNames(r)
	if len(names) != 2 || names[0] != "X" || names[1] != "Y" {
		t.Fatalf("TableNames: got %v, want [X Y]", names)
	}
}
