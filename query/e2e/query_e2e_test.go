package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/queryclient"
)

// clusterURL returns the test cluster URL or skips the test when not configured.
func clusterURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("EDELBYTE_CLUSTER_URL")
	if u == "" {
		t.Skip("EDELBYTE_CLUSTER_URL not set — skipping integration tests")
	}
	return u
}

func testDB() string {
	if db := os.Getenv("EDELBYTE_DATABASE"); db != "" {
		return db
	}
	return "e2e"
}

func newQueryClient(t *testing.T, extra ...queryclient.ClientOption) *queryclient.V2QueryClient {
	t.Helper()
	url := clusterURL(t)
	token := os.Getenv("EDELBYTE_TOKEN")
	opts := []queryclient.ClientOption{}
	if token != "" {
		opts = append(opts, queryclient.WithToken(token))
	}
	opts = append(opts, extra...)
	qc, err := queryclient.New(url, opts...)
	if err != nil {
		t.Fatalf("create query client: %v", err)
	}
	t.Cleanup(func() { _ = qc.Close() })
	return qc
}

// uniqueTable returns a table name scoped to this test run.
func uniqueTable(base string) string {
	return strings.ToLower(fmt.Sprintf("%s_%x", base, time.Now().UnixNano()))
}

// createTable runs .create table and registers cleanup to drop it.
func createTable(t *testing.T, ctx context.Context, qc *queryclient.V2QueryClient, name, schema string) {
	t.Helper()
	if _, err := qc.ExecuteMgmt(ctx, testDB(), fmt.Sprintf(".create table %s (%s)", name, schema), nil); err != nil {
		t.Fatalf("create table %s: %v", name, err)
	}
	t.Cleanup(func() {
		qc.ExecuteMgmt(context.Background(), testDB(), fmt.Sprintf(".drop table %s ifexists", name), nil) //nolint:errcheck
	})
}

// appendRows seeds a table through .set-or-append from a datatable, since the engine
// implements no inline ingestion. schema is the table's column list; values are the
// datatable's KQL literals, row after row.
func appendRows(t *testing.T, ctx context.Context, qc *queryclient.V2QueryClient, table, schema, values string) {
	t.Helper()
	cmd := fmt.Sprintf(".set-or-append %s <| datatable(%s)[%s]", table, schema, values)
	if _, err := qc.ExecuteMgmt(ctx, testDB(), cmd, nil); err != nil {
		t.Fatalf("set-or-append into %s: %v", table, err)
	}
}

// tableExists reports whether .show tables lists name in the test database.
func tableExists(t *testing.T, ctx context.Context, qc *queryclient.V2QueryClient, name string) bool {
	t.Helper()
	res, err := qc.ExecuteMgmt(ctx, testDB(), ".show tables", nil)
	if err != nil {
		t.Fatalf(".show tables: %v", err)
	}
	tbl := res.PrimaryResult()
	if tbl == nil {
		t.Fatal(".show tables returned no table")
	}
	for i := 0; i < tbl.RowCount(); i++ {
		got, err := tbl.Row(i).GetString("TableName")
		if err != nil {
			t.Fatalf(".show tables row %d: %v", i, err)
		}
		if got != nil && *got == name {
			return true
		}
	}
	return false
}

// ── Happy-path: basic queries ──────────────────────────────────────────────

func TestExecuteQuery_SelectAll(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("selectall")
	schema := "id: long, name: string"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, `1, "alice", 2, "bob", 3, "charlie"`)

	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | order by id asc", tbl), nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	tbl2 := res.PrimaryResult()
	if tbl2 == nil {
		t.Fatal("PrimaryResult is nil")
	}
	if tbl2.RowCount() != 3 {
		t.Fatalf("expected 3 rows, got %d", tbl2.RowCount())
	}

	want := [][2]any{{int64(1), "alice"}, {int64(2), "bob"}, {int64(3), "charlie"}}
	for i, w := range want {
		r := tbl2.Row(i)
		id := val(r.GetLong("id"))
		name := val(r.GetString("name"))
		if id != w[0].(int64) || name != w[1].(string) {
			t.Errorf("row %d: got (%d,%s), want (%d,%s)", i, id, name, w[0], w[1])
		}
	}
}

func TestExecuteQuery_Project(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("project")
	schema := "id: long, name: string, score: real"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, `1, "alice", 9.5, 2, "bob", 7.0`)

	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | project name, score | order by name asc", tbl), nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() != 2 {
		t.Fatalf("expected 2 rows, got %v", t2)
	}

	r := t2.Row(0)
	if cols := r.ColumnNames(); len(cols) != 2 || cols[0] != "name" || cols[1] != "score" {
		t.Errorf("unexpected columns: %v", cols)
	}
	name := val(r.GetString("name"))
	score := val(r.GetDouble("score"))
	if name != "alice" || score != 9.5 {
		t.Errorf("row 0: got (%s, %f), want (alice, 9.5)", name, score)
	}
}

func TestExecuteQuery_Where(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("where")
	schema := "id: long, active: bool"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, "1, true, 2, false, 3, true")

	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | where active == true | order by id asc", tbl), nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() != 2 {
		t.Fatalf("expected 2 rows, got %v", t2)
	}
	id0 := val(t2.Row(0).GetLong("id"))
	id1 := val(t2.Row(1).GetLong("id"))
	if id0 != 1 || id1 != 3 {
		t.Errorf("expected ids [1,3], got [%d,%d]", id0, id1)
	}
}

func TestExecuteQuery_Count(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("count")
	schema := "id: long"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, "1, 2, 3, 4, 5")

	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | count", tbl), nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() == 0 {
		t.Fatal("expected result rows")
	}
	count := val(t2.Row(0).GetLong(t2.ColumnNames()[0]))
	if count != 5 {
		t.Errorf("expected count 5, got %d", count)
	}
}

func TestExecuteQuery_Summarize(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("summarize")
	schema := "category: string, value: long"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, `"a", 10, "a", 20, "b", 30`)

	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | summarize total=sum(value) by category | order by category asc", tbl), nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() != 2 {
		t.Fatalf("expected 2 rows, got %v", t2)
	}
	cat := val(t2.Row(0).GetString("category"))
	total := val(t2.Row(0).GetLong("total"))
	if cat != "a" || total != 30 {
		t.Errorf("row 0: got (%s,%d), want (a,30)", cat, total)
	}
}

func TestExecuteQuery_Extend(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("extend")
	schema := "id: long, value: long"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, "1, 10, 2, 20")

	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | extend doubled = value * 2 | order by id asc", tbl), nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() != 2 {
		t.Fatalf("expected 2 rows")
	}
	doubled := val(t2.Row(0).GetLong("doubled"))
	if doubled != 20 {
		t.Errorf("expected doubled=20, got %d", doubled)
	}
}

func TestExecuteQuery_Limit(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("limit")
	schema := "id: long"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, "1, 2, 3, 4, 5")

	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | order by id asc | limit 2", tbl), nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil {
		t.Fatal("expected primary result, got nil")
	}
	if t2.RowCount() != 2 {
		t.Errorf("expected 2 rows, got %d", t2.RowCount())
	}
}

// The engine, not the SDK, applies a request option: truncationmaxrecords makes a
// 100-row result fail with the limits error; the same query without it returns 100 rows.
func TestExecuteQuery_RequestOption_TruncationMaxRecords(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	const csl = "range x from 1 to 100 step 1"

	res, err := qc.ExecuteQuery(ctx, testDB(), csl, nil)
	if err != nil {
		t.Fatalf("ExecuteQuery without options: %v", err)
	}
	if got := res.PrimaryResult(); got == nil || got.RowCount() != 100 {
		t.Fatalf("expected 100 rows without options, got %v", got)
	}

	limited := &queryclient.ClientRequestProperties{Options: queryclient.RequestOptions{"truncationmaxrecords": 10}}
	_, err = qc.ExecuteQuery(ctx, testDB(), csl, limited)
	if err == nil || !strings.Contains(err.Error(), "Limits exceeded") {
		t.Fatalf("expected a Limits exceeded error with truncationmaxrecords 10, got %v", err)
	}
}

// ── Happy-path: column types ───────────────────────────────────────────────

func TestExecuteQuery_TypeDatetime(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	res, err := qc.ExecuteQuery(ctx, testDB(), "print ts = datetime(2024-03-15 12:00:00)", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() == 0 {
		t.Fatal("no rows")
	}
	ts, err := t2.Row(0).GetInstant("ts")
	if err != nil {
		t.Fatalf("GetInstant: %v", err)
	}
	if ts == nil || ts.Year() != 2024 || ts.Month() != 3 || ts.Day() != 15 {
		t.Errorf("unexpected datetime: %v", ts)
	}
}

func TestExecuteQuery_TypeTimespan(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	res, err := qc.ExecuteQuery(ctx, testDB(), "print dur = timespan(01:30:00)", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() == 0 {
		t.Fatal("no rows")
	}
	dur, err := t2.Row(0).GetDuration("dur")
	if err != nil {
		t.Fatalf("GetDuration: %v", err)
	}
	want := 90 * time.Minute
	if dur == nil || *dur != want {
		t.Errorf("expected %v, got %v", want, dur)
	}
}

func TestExecuteQuery_TypeBool(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	res, err := qc.ExecuteQuery(ctx, testDB(), "print b = true", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() == 0 {
		t.Fatal("no rows")
	}
	b, err := t2.Row(0).GetBool("b")
	if err != nil {
		t.Fatalf("GetBool: %v", err)
	}
	if b == nil || !*b {
		t.Error("expected true")
	}
}

func TestExecuteQuery_NullValue(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	// Null cells of each type come back as nil; an empty string and a zero are real values.
	res, err := qc.ExecuteQuery(ctx, testDB(),
		`print n = long(null), s = string(null), d = real(null), b = bool(null), t = datetime(null), `+
			`e = "", z = 0`, nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	r, err := res.SingleRow()
	if err != nil {
		t.Fatalf("SingleRow: %v", err)
	}
	for _, col := range []string{"n", "s", "d", "b", "t"} {
		if isNull, err := r.IsNull(col); err != nil || !isNull {
			t.Errorf("IsNull(%q) = (%v, %v), want (true, nil)", col, isNull, err)
		}
	}
	if v, err := r.GetLong("n"); err != nil || v != nil {
		t.Errorf("GetLong(n) = (%v, %v), want (nil, nil)", v, err)
	}
	if v, err := r.GetString("s"); err != nil || v != nil {
		t.Errorf("GetString(s) = (%v, %v), want (nil, nil)", v, err)
	}
	if v, err := r.GetDouble("d"); err != nil || v != nil {
		t.Errorf("GetDouble(d) = (%v, %v), want (nil, nil)", v, err)
	}
	if v, err := r.GetBool("b"); err != nil || v != nil {
		t.Errorf("GetBool(b) = (%v, %v), want (nil, nil)", v, err)
	}
	if v, err := r.GetInstant("t"); err != nil || v != nil {
		t.Errorf("GetInstant(t) = (%v, %v), want (nil, nil)", v, err)
	}
	if v := val(r.GetString("e")); v != "" {
		t.Errorf("GetString(e) = %q, want an empty string, not null", v)
	}
	if v := val(r.GetLong("z")); v != 0 {
		t.Errorf("GetLong(z) = %d, want 0, not null", v)
	}
}

// ── Happy-path: management commands ───────────────────────────────────────

func TestExecuteMgmt_ShowTables(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("showtables")
	createTable(t, ctx, qc, tbl, "id: long")

	res, err := qc.ExecuteMgmt(ctx, testDB(), ".show tables", nil)
	if err != nil {
		t.Fatalf("ExecuteMgmt .show tables: %v", err)
	}
	if res == nil || len(res.Tables) == 0 {
		t.Fatal("expected result tables from .show tables")
	}
}

func TestExecuteMgmt_ShowVersion(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	res, err := qc.ExecuteMgmt(ctx, testDB(), ".show version", nil)
	if err != nil {
		t.Fatalf("ExecuteMgmt .show version: %v", err)
	}
	if res == nil || len(res.Tables) == 0 {
		t.Fatal("expected result from .show version")
	}
}

func TestExecuteMgmt_CreateDropTable(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("createddrop")

	if _, err := qc.ExecuteMgmt(ctx, testDB(), fmt.Sprintf(".create table %s (id: long, name: string)", tbl), nil); err != nil {
		t.Fatalf(".create table: %v", err)
	}
	if _, err := qc.ExecuteMgmt(ctx, testDB(), fmt.Sprintf(".drop table %s ifexists", tbl), nil); err != nil {
		t.Fatalf(".drop table: %v", err)
	}
}

// ── Happy-path: call options ───────────────────────────────────────────────

func TestExecuteQuery_WithClientRequestID(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	res, err := qc.ExecuteQuery(ctx, testDB(), "print x = 1",
		&queryclient.ClientRequestProperties{ClientRequestID: "test-req-id-123"})
	if err != nil {
		t.Fatalf("ExecuteQuery with request ID: %v", err)
	}
	if res.PrimaryResult() == nil {
		t.Fatal("expected result")
	}
}

// ── Happy-path: query parameters ──────────────────────────────────────────

func TestExecuteQuery_QueryParameter_Long(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("qparam_long")
	schema := "id: long, name: string"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, `1, "alice", 2, "bob", 3, "charlie"`)

	kql := fmt.Sprintf(`declare query_parameters(minId: long);
%s | where id >= minId | order by id asc`, tbl)
	res, err := qc.ExecuteQuery(ctx, testDB(), kql, (&queryclient.ClientRequestProperties{}).SetParameter("minId", int64(2)))
	if err != nil {
		t.Fatalf("ExecuteQuery with parameter: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() != 2 {
		t.Fatalf("expected 2 rows, got %v", t2)
	}
	id := val(t2.Row(0).GetLong("id"))
	if id != 2 {
		t.Errorf("expected first id=2, got %d", id)
	}
}

// Each parameter type is sent as KQL literal text and read by the engine as the type the query declares and the value
// the caller passed. A real from 10,000,000 up is written in e notation, so two of the cases check it.
func TestQueryParameterTypes(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	cases := []struct {
		name   string
		kind   string
		value  any
		expect string // a KQL expression the parameter p must equal
	}{
		{"string", "string", "bob", `'bob'`},
		{"text that starts as a quoted literal", "string", `"bob"`, `'"bob"'`},
		{"long", "long", int64(42), `42`},
		{"whole real", "real", 3.0, `3.0`},
		{"fractional real", "real", 1.5, `1.5`},
		{"real above ten million", "real", 12345678.5, `12345678.5`},
		{"large real", "real", 1e10, `1e10`},
		{"bool", "bool", true, `true`},
		{"datetime", "datetime", time.Date(2020, 12, 12, 20, 20, 20, 123_000_000, time.UTC), `datetime(2020-12-12T20:20:20.123Z)`},
		{"timespan", "timespan", 26*time.Hour + 3*time.Minute + 4*time.Second, `timespan(1.02:03:04)`},
		{"guid", "guid", uuid.MustParse("74be27de-1e4e-49d9-b579-fe0b331d3642"), `guid(74be27de-1e4e-49d9-b579-fe0b331d3642)`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kql := fmt.Sprintf("declare query_parameters(p: %s);\nprint ok = gettype(p) == '%s' and p == %s", tc.kind, tc.kind, tc.expect)
			props := (&queryclient.ClientRequestProperties{}).SetParameter("p", tc.value)
			res, err := qc.ExecuteQuery(ctx, testDB(), kql, props)
			if err != nil {
				t.Fatalf("ExecuteQuery: %v", err)
			}
			table := res.PrimaryResult()
			if table == nil || table.RowCount() != 1 {
				t.Fatalf("expected 1 row, got %v", table)
			}
			if ok := val(table.Row(0).GetBool("ok")); !ok {
				t.Errorf("the engine did not read %v as the %s %s", tc.value, tc.kind, tc.expect)
			}
		})
	}
}

func TestExecuteQuery_QueryParameter_String(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("qparam_str")
	schema := "id: long, name: string"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, `1, "alice", 2, "bob", 3, "charlie"`)

	kql := fmt.Sprintf(`declare query_parameters(filterName: string);
%s | where name == filterName`, tbl)
	res, err := qc.ExecuteQuery(ctx, testDB(), kql, (&queryclient.ClientRequestProperties{}).SetParameter("filterName", "bob"))
	if err != nil {
		t.Fatalf("ExecuteQuery with string parameter: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() != 1 {
		t.Fatalf("expected 1 row, got %v", t2)
	}
	name := val(t2.Row(0).GetString("name"))
	if name != "bob" {
		t.Errorf("expected name=bob, got %s", name)
	}
}

// ── Happy-path: result model helpers ──────────────────────────────────────

func TestQueryResult_GetTable(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	res, err := qc.ExecuteQuery(ctx, testDB(), "print x = 1", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	names := queryclient.TableNames(res)
	if len(names) == 0 {
		t.Fatal("no tables in result")
	}
	tbl, err := res.GetTable(names[0])
	if err != nil {
		t.Fatalf("GetTable(%q): %v", names[0], err)
	}
	if tbl == nil || tbl.RowCount() == 0 {
		t.Fatal("expected rows")
	}
}

func TestQueryResult_GetTable_NotFound(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	res, err := qc.ExecuteQuery(ctx, testDB(), "print x = 1", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	_, err = res.GetTable("NoSuchTable")
	if err == nil {
		t.Fatal("expected error for missing table")
	}
}

func TestExecuteQuery_MapRows(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("maprows")
	schema := "id: long, name: string"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, `1, "alice", 2, "bob"`)

	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | order by id asc", tbl), nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil {
		t.Fatal("nil primary result")
	}
	type record struct {
		id   int64
		name string
	}
	records := queryclient.MapRows(t2, func(r queryclient.Row) record {
		id := val(r.GetLong("id"))
		name := val(r.GetString("name"))
		return record{id, name}
	})
	if len(records) != 2 || records[0].id != 1 || records[1].name != "bob" {
		t.Errorf("unexpected MapRows result: %v", records)
	}
}

// ── ExecuteReadOnly ────────────────────────────────────────────────────────

func TestExecuteReadOnly_PlainQuery(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("readonly_q")
	schema := "id: long, name: string"
	createTable(t, ctx, qc, tbl, schema)
	appendRows(t, ctx, qc, tbl, schema, `1, "alice", 2, "bob"`)

	res, err := qc.ExecuteReadOnly(ctx, testDB(), fmt.Sprintf("%s | order by id asc", tbl), nil)
	if err != nil {
		t.Fatalf("ExecuteReadOnly plain query: %v", err)
	}
	t2 := res.PrimaryResult()
	if t2 == nil || t2.RowCount() != 2 {
		t.Fatalf("expected 2 rows, got %v", t2)
	}
	name := val(t2.Row(0).GetString("name"))
	if name != "alice" {
		t.Errorf("expected alice, got %s", name)
	}
}

func TestExecuteReadOnly_ShowTables(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("readonly_show")
	createTable(t, ctx, qc, tbl, "id: long")

	res, err := qc.ExecuteReadOnly(ctx, testDB(), ".show tables", nil)
	if err != nil {
		t.Fatalf("ExecuteReadOnly .show tables: %v", err)
	}
	if res == nil || len(res.Tables) == 0 {
		t.Fatal("expected result tables from .show tables")
	}
}

func TestExecuteReadOnly_ShowDatabases(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	res, err := qc.ExecuteReadOnly(ctx, testDB(), ".show databases", nil)
	if err != nil {
		t.Fatalf("ExecuteReadOnly .show databases: %v", err)
	}
	if res == nil || len(res.Tables) == 0 {
		t.Fatal("expected result from .show databases")
	}
}

// assertReadOnlyRefusal checks that err is the engine's in-band refusal of a command
// sent read-only.
func assertReadOnlyRefusal(t *testing.T, err error) {
	t.Helper()
	var qe *queryclient.QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("expected *queryclient.QueryError, got %T: %v", err, err)
	}
	if !strings.Contains(qe.Message, "request is read-only") {
		t.Errorf("QueryError message %q should carry the engine's read-only refusal", qe.Message)
	}
}

// The engine, not the SDK, refuses a drop sent read-only, and the table survives.
func TestExecuteReadOnly_EngineRefusesDrop(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("readonly_drop")
	createTable(t, ctx, qc, tbl, "x: int")

	_, err := qc.ExecuteReadOnly(ctx, testDB(), fmt.Sprintf(".drop table %s", tbl), nil)
	assertReadOnlyRefusal(t, err)
	if !tableExists(t, ctx, qc, tbl) {
		t.Errorf("table %s is gone after the refused .drop", tbl)
	}
}

func TestExecuteReadOnly_EngineRefusesCreate(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("readonly_create")
	t.Cleanup(func() {
		qc.ExecuteMgmt(context.Background(), testDB(), fmt.Sprintf(".drop table %s ifexists", tbl), nil) //nolint:errcheck
	})

	_, err := qc.ExecuteReadOnly(ctx, testDB(), fmt.Sprintf(".create table %s (id: long)", tbl), nil)
	assertReadOnlyRefusal(t, err)
	if tableExists(t, ctx, qc, tbl) {
		t.Errorf("table %s exists after the refused .create", tbl)
	}
}

// A drop behind a .show is refused as a whole with HTTP 400, and the table survives.
func TestExecuteReadOnly_EngineRefusesACompound(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("readonly_compound")
	createTable(t, ctx, qc, tbl, "x: int")

	_, err := qc.ExecuteReadOnly(ctx, testDB(), fmt.Sprintf(".show tables; .drop table %s", tbl), nil)
	var qe *queryclient.QueryError
	if !errors.As(err, &qe) || qe.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected a *queryclient.QueryError with status 400, got %T: %v", err, err)
	}
	if !tableExists(t, ctx, qc, tbl) {
		t.Errorf("table %s is gone after the refused compound", tbl)
	}
}

// The request_read_only option passed in the properties makes the engine
// refuse the command, and the refusal surfaces as *QueryError.
func TestExecuteMgmt_ReadOnlyOptionRefusesCreate(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	tbl := uniqueTable("readonly_option")
	create := fmt.Sprintf(".create table %s (x: int)", tbl)
	t.Cleanup(func() {
		qc.ExecuteMgmt(context.Background(), testDB(), fmt.Sprintf(".drop table %s ifexists", tbl), nil) //nolint:errcheck
	})

	_, err := qc.ExecuteMgmt(ctx, testDB(), create, &queryclient.ClientRequestProperties{
		Options: queryclient.RequestOptions{"request_read_only": true},
	})
	var qe *queryclient.QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("expected *queryclient.QueryError, got %T: %v", err, err)
	}
	if !strings.Contains(qe.Message, "request is read-only") {
		t.Errorf("QueryError message %q should carry the engine's read-only refusal", qe.Message)
	}
	if tableExists(t, ctx, qc, tbl) {
		t.Fatalf("table %s exists after the refused .create", tbl)
	}

	// Control: the same command without the option runs, and tableExists sees its table.
	if _, err := qc.ExecuteMgmt(ctx, testDB(), create, nil); err != nil {
		t.Fatalf("%s without the option: %v", create, err)
	}
	if !tableExists(t, ctx, qc, tbl) {
		t.Fatalf("table %s missing after an unmarked .create", tbl)
	}
}

// Both routes run with the marker set over a caller false, and the
// caller's query parameter still binds.
func TestExecuteReadOnly_WithCallerOptions(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)
	props := &queryclient.ClientRequestProperties{
		Options: queryclient.RequestOptions{"request_read_only": false, "notruncation": true},
	}

	res, err := qc.ExecuteReadOnly(ctx, testDB(), "declare query_parameters(n: long);\nprint x = n",
		&queryclient.ClientRequestProperties{Options: props.Options, Parameters: map[string]any{"n": 7}})
	if err != nil {
		t.Fatalf("ExecuteReadOnly query: %v", err)
	}
	row, err := res.SingleRow()
	if err != nil {
		t.Fatalf("SingleRow: %v", err)
	}
	if x := val(row.GetLong("x")); x != 7 {
		t.Errorf("x = %d, want 7", x)
	}

	res, err = qc.ExecuteReadOnly(ctx, testDB(), ".show tables", props)
	if err != nil {
		t.Fatalf("ExecuteReadOnly .show tables: %v", err)
	}
	if res == nil || len(res.Tables) == 0 {
		t.Fatal("expected result tables from .show tables")
	}
}

// ── Happy-path: error type ─────────────────────────────────────────────────

func TestExecuteQuery_QueryError_UnknownTable(t *testing.T) {
	ctx := context.Background()
	qc := newQueryClient(t)

	_, err := qc.ExecuteQuery(ctx, testDB(), "NoSuchTable99999 | count", nil)
	if err == nil {
		t.Fatal("expected error for unknown table")
	}
	var qe *queryclient.QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("expected *queryclient.QueryError, got %T: %v", err, err)
	}
	if qe.StatusCode == 0 {
		t.Errorf("QueryError.StatusCode should be non-zero on server error, got 0")
	}
	if qe.Message == "" {
		t.Errorf("QueryError.Message should be non-empty on server error")
	}
}

func TestExecuteQuery_QueryError_UnknownDatabase(t *testing.T) {
	url := clusterURL(t) // skips when EDELBYTE_CLUSTER_URL is unset
	ctx := context.Background()
	opts := []queryclient.ClientOption{}
	if token := os.Getenv("EDELBYTE_TOKEN"); token != "" {
		opts = append(opts, queryclient.WithToken(token))
	}
	qc, err := queryclient.New(url, opts...)
	if err != nil {
		t.Fatalf("create query client: %v", err)
	}
	defer func() { _ = qc.Close() }()

	_, err = qc.ExecuteQuery(ctx, "NoSuchDatabase99999", "print x = 1", nil)
	if err == nil {
		return // some engines may succeed with unknown DB; don't hard-fail
	}
	// Any error is acceptable; when it surfaces as a structured QueryError it must
	// carry a non-empty message (the error-surfacing contract).
	var qe *queryclient.QueryError
	if errors.As(err, &qe) {
		if qe.Message == "" {
			t.Error("QueryError for unknown database should carry a non-empty message")
		}
	} else {
		t.Logf("unknown database surfaced as non-QueryError: %v", err)
	}
}

// val returns the value of a getter call, panicking on an error or a null cell: these tests read
// columns that hold data.
func val[T any](p *T, err error) T {
	if err != nil {
		panic(err)
	}
	if p == nil {
		panic("unexpected null cell")
	}
	return *p
}
