package queryclient

// Unit tests for the ingest-outcome pieces the shared fixtures cannot reach: the shape gate and its
// anchor, the nil-GUID/blank placeholder rule, the identity-column null rule, HasErrors
// accumulation, the unknown-FailureKind rule, the TOC enrichment edge cases, the guard-before-
// enrichment ordering, the errors' membership in the management-error family, the wire-order
// tie-break and broken-schema refusal of the table resolution, and the HasErrors consistency
// gate in both directions.
//
// Everything asserted here has to be a local test: the engine never emits the response
// that would separate a correct implementation from a wrong one, so no honest shared fixture
// can discriminate these rules.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// table builds a raw v1 result table from column names and JSON cell texts.
func table(name string, cols []string, rows ...[]string) ResultTable {
	columns := make([]ResultColumn, len(cols))
	for i, c := range cols {
		columns[i] = ResultColumn{ColumnName: c}
	}
	cells := make([][]json.RawMessage, len(rows))
	for i, row := range rows {
		cells[i] = make([]json.RawMessage, len(row))
		for j, cell := range row {
			cells[i][j] = json.RawMessage(cell)
		}
	}
	return ResultTable{TableName: name, Columns: columns, Rows: cells}
}

// v1Body renders tables as a /v1/rest/mgmt response body, so a synthetic response can be run
// through the real ExecuteMgmt path (transport mocked, everything else real).
func v1Body(tables ...ResultTable) []byte {
	var sb strings.Builder
	sb.WriteString(`{"Tables":[`)
	for i, tbl := range tables {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString(`{"TableName":` + jsonQuote(tbl.TableName) + `,"Columns":[`)
		for j, col := range tbl.Columns {
			if j > 0 {
				sb.WriteString(",")
			}
			sb.WriteString(`{"ColumnName":` + jsonQuote(col.ColumnName) + `,"ColumnType":"string"}`)
		}
		sb.WriteString(`],"Rows":[`)
		for j, row := range tbl.Rows {
			if j > 0 {
				sb.WriteString(",")
			}
			sb.WriteString("[")
			for k, cell := range row {
				if k > 0 {
					sb.WriteString(",")
				}
				sb.Write(cell)
			}
			sb.WriteString("]")
		}
		sb.WriteString(`]}`)
	}
	sb.WriteString(`]}`)
	return []byte(sb.String())
}

func jsonQuote(s string) string {
	quoted, err := json.Marshal(s)
	if err != nil {
		return `""`
	}
	return string(quoted)
}

var ingestColumns = []string{
	"TabletId", "ContainerId", "RowsIngested", "HasErrors", "RecordsSkipped", "RecordsRecovered",
}

var failureColumns = []string{"IngestionSourcePath", "ErrorCode", "Details", "FailureKind"}

var tocColumns = []string{"Ordinal", "Kind", "Name", "Id", "PrettyName"}

const nilGUIDCell = `"00000000-0000-0000-0000-000000000000"`

// A management result that is not an ingest outcome parses to (nil, nil): the caller can use
// the parser as a probe, and the ExecuteMgmt guard stays off responses it does not own.
func TestParseIngestCommandResult_NotIngestShaped(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", []string{"TableName", "DatabaseName"}, []string{`"Events"`, `"Samples"`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("a non-ingest result must not error: %v", err)
	}
	if got != nil {
		t.Errorf("got %+v, want nil for a non-ingest result", got)
	}
}

// The shape gate is all four identity columns, and a smaller set never claims the
// shape. `.set`, `.set-or-append` and `.set-or-replace` return SET_COMMAND_RESULT, which shares
// RowsIngested with INGEST_RESULT and nothing else, so an earlier gate that anchored on any
// single identity column made a normal .set-or-append claim the ingest shape and fail the
// all-four check with a parse error. The guard runs on every management response,
// so this is a live regression path, not an edge case. This test keeps the whole management
// path covered; the other five colliding schemas are in the table-driven test below.
func TestSetCommandResult_IsNotAnIngestResult(t *testing.T) {
	setResult := table("Table_0",
		[]string{"TableName", "DatabaseName", "RowsIngested", "Operation"},
		[]string{`"Events"`, `"Samples"`, `100`, `"Append"`})

	result := &QueryResult{Tables: []ResultTable{setResult}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("a SET_COMMAND_RESULT must not fail the ingest parse: %v", err)
	}
	if got != nil {
		t.Errorf("got %+v, want nil: RowsIngested alone must not anchor the shape gate", got)
	}
	if err := assertNoIngestCommandFailure(result); err != nil {
		t.Errorf("the guard must stay off a SET_COMMAND_RESULT: %v", err)
	}

	// The whole management path, not just the parser: this is the call that regressed.
	c := mockClient(t, v1Body(setResult))
	res, err := c.ExecuteMgmt(context.Background(), "db",
		`.set-or-append Events <| Source | project Id, Name`, nil)
	if err != nil {
		t.Fatalf(".set-or-append must return normally: %v", err)
	}
	if res == nil || len(res.Tables) != 1 {
		t.Error("the .set-or-append result must come back intact")
	}
}

// The sentinel is "the id names nothing", never "the row ingested nothing". Keying on
// RowsIngested == 0 passes every shared fixture, because they all carry 0 on exactly the
// placeholder row, and it would make a real tablet that committed no rows disappear.
func TestParseIngestCommandResult_ZeroRowTabletIsStillATablet(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0",
			[]string{"TabletId", "ContainerId", "RowsIngested", "HasErrors"},
			[]string{`"44444444-4444-4444-4444-444444444444"`, `"c"`, `0`, `false`}),
	}}
	parsed, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if parsed == nil || len(parsed.Tablets) != 1 {
		t.Fatalf("tablets = %+v, want exactly one (a 0-row tablet is still a tablet)", parsed)
	}
	if parsed.Outcome != IngestOutcomeSucceeded {
		t.Errorf("outcome = %v, want Succeeded", parsed.Outcome)
	}
}

// Refusing "some identity columns but not all" broke five commands that
// carry exactly one of them, so the fingerprint is the full set: renaming TabletId leaves three
// of four and the response reads as another command's result. Only reachable if the engine makes
// a breaking change to INGEST_RESULT, which the SDK would have to follow anyway.
func TestParseIngestCommandResult_RenamedTabletIDIsNotAnIngest(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0",
			[]string{"TabletIdentifier", "ContainerId", "RowsIngested", "HasErrors"},
			[]string{`"a"`, `"c"`, `10`, `false`}),
	}}
	parsed, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("err = %v, want nil (not an ingest result)", err)
	}
	if parsed != nil {
		t.Errorf("parsed = %+v, want nil", parsed)
	}
}

// Every engine schema that shares an identity column with INGEST_RESULT must read as
// "not an ingest". Taken from the engine's command result schemas; no shared fixture
// carries another command's result shape, so this has to be a language-local test.
func TestParseIngestCommandResult_CollidingCommandShapes(t *testing.T) {
	shapes := map[string][]string{
		"SHOW_TABLET_DETAILS":             {"TabletId", "RecordCount", "StripeCount"},
		"MERGE_TABLETS_RESULT":            {"TabletId", "State", "RowCount"},
		"DROP_DATA_RESULT":                {"TabletId", "Status"},
		"ATTACH_TABLET_RESULT":            {"TabletId", "TableName", "RowCount"},
		"SHOW_CLUSTER_SCRATCH_CONTAINERS": {"Kind", "Pool", "ContainerId"},
		"SET_COMMAND_RESULT":              {"TableName", "DatabaseName", "RowsIngested", "Operation"},
	}
	for schema, columns := range shapes {
		t.Run(schema, func(t *testing.T) {
			cells := make([]string, len(columns))
			for i := range columns {
				cells[i] = `"x"`
			}
			result := &QueryResult{Tables: []ResultTable{table("Table_0", columns, cells)}}
			parsed, err := ParseIngestCommandResult(result)
			if err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if parsed != nil {
				t.Errorf("parsed = %+v, want nil (not an ingest result)", parsed)
			}
		})
	}
}

// A primary that is recognizably an ingest result but lacks a required column fails typed —
// it is never reported as an empty success, and ExecuteMgmt surfaces the same error rather
// than handing back a result that looks clean.
func TestParseIngestCommandResult_PartiallyRecognizedFailsTyped(t *testing.T) {
	// TabletId anchors the shape; HasErrors/ContainerId are missing.
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", []string{"TabletId", "RowsIngested"}, []string{nilGUIDCell, `0`}),
		table("Failures", failureColumns,
			[]string{`"src"`, `"BadRequest"`, `"broken"`, `"Permanent"`}),
	}}
	_, err := ParseIngestCommandResult(result)
	var shape *ResultShapeError
	if !errors.As(err, &shape) {
		t.Fatalf("error = %v (%T), want *ResultShapeError", err, err)
	}
	for _, want := range []string{"HasErrors", "ContainerId"} {
		if !strings.Contains(shape.Message, want) {
			t.Errorf("message %q should name the missing column %q", shape.Message, want)
		}
	}
	if err := assertNoIngestCommandFailure(result); err == nil {
		t.Error("an unreadable ingest primary must not return normally")
	}
}

// The parse error is reachable through both error families a caller may already
// match — the client-side shape error and the management-error family ExecuteMgmt raises — so
// existing error handling around a management call keeps holding now that the call reads
// cells. The underlying row-reader sentinel stays matchable too.
func TestIngestCommandParseError_IsInBothErrorFamilies(t *testing.T) {
	err := error(&IngestCommandParseError{Message: "broken", Cause: ErrTypeMismatch})
	var parse *IngestCommandParseError
	var shape *ResultShapeError
	var qe *QueryError
	if !errors.As(err, &parse) {
		t.Fatal("want *IngestCommandParseError")
	}
	if !errors.As(err, &shape) {
		t.Fatal("the parse error must also match *ResultShapeError")
	}
	if !errors.As(err, &qe) {
		t.Fatal("the parse error must also match *QueryError (management-error family)")
	}
	if qe.StatusCode != 200 {
		t.Errorf("StatusCode = %d, want 200 for an in-band failure", qe.StatusCode)
	}
	var f Error // an unreadable shape is the service's, permanent, and carries no engine code
	if !errors.As(err, &f) || f.Origin() != OriginService || f.HTTPStatus() != 200 || !f.Permanent() || f.ErrorCode() != "" {
		t.Errorf("as an Error: %v, want service, 200, permanent, no code", f)
	}
	if !errors.Is(err, ErrTypeMismatch) {
		t.Error("the underlying row-reader error must stay matchable")
	}
}

// The same, through the real path: the guard reads cells inside ExecuteMgmt, which it never
// did before, so an uninterpretable cell must surface as the typed parse error inside the
// management-error family rather than as a raw row-reader failure — otherwise a caller's
// existing error handling around a management call stops holding.
func TestExecuteMgmt_UnreadableIngestCellStaysInTheErrorFamily(t *testing.T) {
	// RowsIngested is a long; a string cell there cannot be converted.
	broken := table("Table_0", ingestColumns,
		[]string{`"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`, `"c"`, `"lots"`, `false`, `null`, `null`})

	_, err := ParseIngestCommandResult(&QueryResult{Tables: []ResultTable{broken}})
	var parse *IngestCommandParseError
	if !errors.As(err, &parse) {
		t.Fatalf("error = %v (%T), want *IngestCommandParseError", err, err)
	}
	if !errors.Is(err, ErrTypeMismatch) {
		t.Error("the underlying row-reader error must stay matchable")
	}
	for _, want := range []string{"Table_0", "row 0", colRowsIngested} {
		if !strings.Contains(parse.Message, want) {
			t.Errorf("message %q should locate the bad cell (%q)", parse.Message, want)
		}
	}

	c := mockClient(t, v1Body(broken))
	_, err = c.ExecuteMgmt(context.Background(), "db", ".ingest into table Events (\"s3://b/f\")", nil)
	if !errors.As(err, &parse) {
		t.Fatalf("ExecuteMgmt error = %v (%T), want *IngestCommandParseError", err, err)
	}
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatal("ExecuteMgmt must not hand back an error outside the management-error family")
	}
}

// A `Failures` set next to some other command's primary schema is not an ingest outcome: the
// guard's shape gate keeps it off and the rows stay reachable by name.
func TestAssertNoIngestCommandFailure_ForeignPrimarySchema(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", []string{"JobId", "State"}, []string{`"abc"`, `"Failed"`}),
		table("Failures", failureColumns,
			[]string{`"All"`, `"Other"`, `"nope"`, `"Transient"`}),
	}}
	if err := assertNoIngestCommandFailure(result); err != nil {
		t.Errorf("a foreign primary schema must return normally, got %v", err)
	}
	if _, err := result.GetTable("Failures"); err != nil {
		t.Errorf("the Failures rows must stay reachable by name: %v", err)
	}
}

// The raise is decided by the primary's tablet rows alone. A response that
// committed nothing still raises when its `Failures` set never reached the client — because
// the engine did not emit a TOC, or the ordinal did not map, or one cell did not read exactly
// "Failures". Keying the raise on that name was a four-link chain, and breaking any link
// restored the silent-success bug this feature exists to close.
func TestAssertNoIngestCommandFailure_TotalFailureWithoutFailuresSet(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns,
			[]string{nilGUIDCell, nilGUIDCell, `0`, `true`, `null`, `null`}),
	}}
	err := assertNoIngestCommandFailure(result)
	var ice *IngestCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("error = %v (%T), want *IngestCommandError with no Failures set", err, err)
	}
	if len(ice.Failures()) != 0 {
		t.Errorf("Failures = %+v, want none", ice.Failures())
	}
	if ice.Result.Outcome != IngestOutcomeFailed {
		t.Errorf("Outcome = %q, want %q", ice.Result.Outcome, IngestOutcomeFailed)
	}
	// The message must say the detail is missing rather than promise detail it does not have.
	if !strings.Contains(ice.Error(), "no failure detail") {
		t.Errorf("message %q should say no failure detail reached the client", ice.Error())
	}
}

// A FailureKind the SDK does not know keeps its raw value and normalizes to Unknown — never
// to permanent or transient. Matching ignores surrounding whitespace and case, which is a
// spelling difference rather than a semantic guess.
func TestIngestFailure_KindNormalization(t *testing.T) {
	for raw, want := range map[string]FailureKind{
		"Permanent":   FailureKindPermanent,
		" Permanent ": FailureKindPermanent,
		"permanent":   FailureKindPermanent,
		"\tTRANSIENT": FailureKindTransient,
		"Transient\n": FailureKindTransient,
		"Sporadic":    FailureKindUnknown,
		"":            FailureKindUnknown,
		"   ":         FailureKindUnknown,
		"Perm":        FailureKindUnknown,
	} {
		f := IngestFailure{FailureKind: raw}
		if got := f.Kind(); got != want {
			t.Errorf("Kind(%q) = %q, want %q", raw, got, want)
		}
		if f.FailureKind != raw {
			t.Errorf("raw FailureKind = %q, want %q preserved verbatim", f.FailureKind, raw)
		}
	}
}

// The nil-GUID row is a placeholder, not a tablet: no tablet entry, no whole-command totals
// read from it, and the outcome is a total failure.
func TestParseIngestCommandResult_NilGUIDRowIsNotATablet(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns,
			[]string{nilGUIDCell, nilGUIDCell, `0`, `true`, `7`, `9`}),
		table("Failures", failureColumns,
			[]string{`"All"`, `"Other"`, `"nothing landed"`, `"Transient"`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("ParseIngestCommandResult: %v", err)
	}
	if len(got.Tablets) != 0 {
		t.Errorf("Tablets = %+v, want none", got.Tablets)
	}
	if got.RecordsSkipped != nil || got.RecordsRecovered != nil {
		t.Error("totals must not be read from the placeholder row")
	}
	if got.Outcome != IngestOutcomeFailed {
		t.Errorf("Outcome = %q, want %q", got.Outcome, IngestOutcomeFailed)
	}
}

// The sentinel test: a primary holding a real tablet row AND a placeholder row.
// The engine never mixes the two, so no fixture can separate "filter the row whose TabletId is
// a placeholder" from "the primary had exactly one row" or "filter rows with RowsIngested 0".
// The placeholder rule reaches past the nil GUID: an empty or whitespace-only id counts too,
// because "no id" must never read as "a tablet landed".
func TestParseIngestCommandResult_PlaceholderRowNextToARealTablet(t *testing.T) {
	const realTablet = `"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`
	for name, placeholder := range map[string]string{
		"nil GUID":        nilGUIDCell,
		"empty":           `""`,
		"single space":    `" "`,
		"whitespace only": `"\t \n"`,
	} {
		t.Run(name, func(t *testing.T) {
			// A placeholder row that carries a non-zero RowsIngested and its own totals: an
			// implementation filtering on RowsIngested == 0, or reading the totals off row 0,
			// fails here.
			result := &QueryResult{Tables: []ResultTable{
				table("Table_0", ingestColumns,
					[]string{placeholder, nilGUIDCell, `42`, `false`, `99`, `98`},
					[]string{realTablet, `"c"`, `10`, `false`, `3`, `1`}),
			}}
			got, err := ParseIngestCommandResult(result)
			if err != nil {
				t.Fatalf("ParseIngestCommandResult: %v", err)
			}
			if len(got.Tablets) != 1 {
				t.Fatalf("Tablets = %+v, want exactly the one real tablet", got.Tablets)
			}
			if got.Tablets[0].RowsIngested != 10 {
				t.Errorf("Tablets[0] = %+v, want the real tablet's 10 rows", got.Tablets[0])
			}
			if got.RecordsSkipped == nil || *got.RecordsSkipped != 3 {
				t.Errorf("RecordsSkipped = %v, want 3 (the first *tablet* row)", got.RecordsSkipped)
			}
			if got.RecordsRecovered == nil || *got.RecordsRecovered != 1 {
				t.Errorf("RecordsRecovered = %v, want 1", got.RecordsRecovered)
			}
			if got.Outcome != IngestOutcomeSucceeded {
				t.Errorf("Outcome = %q, want %q (a tablet landed)", got.Outcome,
					IngestOutcomeSucceeded)
			}
			if err := assertNoIngestCommandFailure(result); err != nil {
				t.Errorf("a committed tablet must not raise: %v", err)
			}
		})
	}
}

// A null in one of the four identity columns is malformed, not a sentinel. The
// engine declares them non-nullable, so coercing a null to ""/0 would invent data — and a
// null TabletId read as the empty placeholder would be a second, quieter way to reach the same
// verdict. Both readings are loud; the typed failure is the one every SDK shares.
func TestParseIngestCommandResult_NullIdentityColumnFailsTyped(t *testing.T) {
	rows := map[string][]string{
		"TabletId":     {`null`, `"c"`, `10`, `false`, `null`, `null`},
		"ContainerId":  {`"a"`, `null`, `10`, `false`, `null`, `null`},
		"RowsIngested": {`"a"`, `"c"`, `null`, `false`, `null`, `null`},
		"HasErrors":    {`"a"`, `"c"`, `10`, `null`, `null`, `null`},
	}
	for col, row := range rows {
		t.Run(col, func(t *testing.T) {
			result := &QueryResult{Tables: []ResultTable{
				table("Table_0", ingestColumns, row),
			}}
			_, err := ParseIngestCommandResult(result)
			var parse *IngestCommandParseError
			if !errors.As(err, &parse) {
				t.Fatalf("error = %v (%T), want *IngestCommandParseError", err, err)
			}
			if !strings.Contains(parse.Message, col) {
				t.Errorf("message %q should name the null column %q", parse.Message, col)
			}
			if !strings.Contains(parse.Message, "non-nullable") {
				t.Errorf("message %q should say the column is non-nullable", parse.Message)
			}
		})
	}
}

// HasErrors is OR-accumulated over every row of the primary. The engine writes
// it uniformly across the rows of one response, so a first-row read, a last-row read and an
// accumulation agree on every engine-real body — including the multi-tablet fixture, which
// carries true on both rows. Only a synthetic mixed payload discriminates them, in both
// directions.
func TestParseIngestCommandResult_HasErrorsAccumulatesAcrossRows(t *testing.T) {
	cases := map[string][]bool{
		"false then true": {false, true},
		"true then false": {true, false},
		"middle row only": {false, true, false},
		"none set":        {false, false},
	}
	for name, flags := range cases {
		t.Run(name, func(t *testing.T) {
			rows := make([][]string, 0, len(flags))
			want := false
			for i, flag := range flags {
				want = want || flag
				rows = append(rows, []string{
					`"tablet-` + string(rune('a'+i)) + `"`, `"c"`, `10`,
					map[bool]string{true: `true`, false: `false`}[flag], `null`, `null`,
				})
			}
			// The failures row keeps the mixed payloads consistent (HasErrors true demands
			// failure rows) and cannot mask the read strategy under test: a first-row read still
			// reports false for "false then true" and "middle row only" and fails the assertion.
			result := &QueryResult{Tables: []ResultTable{
				table("Table_0", ingestColumns, rows...),
				table("Table_1", failureColumns,
					[]string{`"src"`, `"BadRequest"`, `"broken"`, `"Permanent"`}),
			}}
			got, err := ParseIngestCommandResult(result)
			if err != nil {
				t.Fatalf("ParseIngestCommandResult: %v", err)
			}
			if got.HasErrors != want {
				t.Errorf("HasErrors = %v, want %v for %v", got.HasErrors, want, flags)
			}
			if len(got.Tablets) != len(flags) {
				t.Errorf("Tablets = %d, want %d", len(got.Tablets), len(flags))
			}
		})
	}
}

// The ingest primary is the first table carrying all four identity columns, in
// wire order, and the failures set is found by its own fingerprint. Neither is chosen by name
// or by position, so a response whose failures set comes first is still read as an ingest. The
// tables here are named positionally, exactly as the v1 wire delivers them, so nothing but the
// column fingerprints can bind them.
func TestParseIngestCommandResult_FailuresSetIsNeverTheIngestPrimary(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", failureColumns,
			[]string{`"src"`, `"BadRequest"`, `"corrupt"`, `"Permanent"`}),
		table("Table_1", ingestColumns,
			[]string{nilGUIDCell, nilGUIDCell, `0`, `true`, `null`, `null`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("ParseIngestCommandResult: %v", err)
	}
	if got == nil {
		t.Fatal("the Failures set must not shadow the ingest primary")
	}
	if got.Outcome != IngestOutcomeFailed || len(got.Failures) != 1 {
		t.Errorf("Outcome = %q with %d failure(s), want Failed with 1",
			got.Outcome, len(got.Failures))
	}
}

// The whole-command totals come from the first tablet row only.
// Summing yields 5/9 here, a last-row read yields 5/5, and both differ from the expected 0/4,
// so this payload discriminates every wrong aggregation. No honest fixture can: the engine
// writes the totals once and nulls the rest, so "3 + null" and "first row" both yield 3.
func TestParseIngestCommandResult_TotalsFromFirstTabletRowOnly(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns,
			[]string{`"a"`, `"c"`, `10`, `false`, `0`, `4`},
			[]string{`"b"`, `"c"`, `20`, `false`, `5`, `5`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("ParseIngestCommandResult: %v", err)
	}
	if got.RecordsSkipped == nil || *got.RecordsSkipped != 0 {
		t.Errorf("RecordsSkipped = %v, want a reported 0", got.RecordsSkipped)
	}
	if got.RecordsRecovered == nil || *got.RecordsRecovered != 4 {
		t.Errorf("RecordsRecovered = %v, want 4", got.RecordsRecovered)
	}
	if got.Outcome != IngestOutcomeSucceeded || len(got.Tablets) != 2 {
		t.Errorf("Outcome = %q with %d tablet(s), want Succeeded with 2",
			got.Outcome, len(got.Tablets))
	}
}

// A broken failures set fails typed, on the shape the v1 wire actually emits.
// Data tables arrive as Table_N and the logical name exists only because TOC enrichment copies
// a PrettyName cell over it, so a refusal keyed on the name went silent on exactly the response
// that needs it loud: one blanked cell and a partial success was reported with its failure
// detail dropped. The fingerprint is two of the four failures columns, because
// EXECUTE_DATABASE_SCRIPT_RESULT carries Details alone.
func TestParseIngestCommandResult_BrokenFailuresSetFailsTyped(t *testing.T) {
	body := func(prettyName string) *QueryResult {
		tables := []ResultTable{
			table("Table_0", ingestColumns,
				[]string{`"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`, `"c"`, `10`, `true`, `null`, `null`}),
			// Three of the four failures columns: FailureKind is missing.
			table("Table_1", []string{"IngestionSourcePath", "ErrorCode", "Details"},
				[]string{`"src://a"`, `"BadRequest"`, `"parse error"`}),
			table("Table_2", tocColumns,
				[]string{`0`, `"QueryResult"`, `"PrimaryResult"`, `"id-0"`, `""`},
				[]string{`1`, `"QueryResult"`, `"PrimaryResult"`, `"id-1"`, `"` + prettyName + `"`}),
		}
		enrichV1TablesFromTOC(tables)
		return &QueryResult{Tables: tables}
	}
	for name, prettyName := range map[string]string{
		"named by the TOC": failuresTableName,
		"name blanked":     "",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseIngestCommandResult(body(prettyName))
			var shape *ResultShapeError
			if !errors.As(err, &shape) {
				t.Fatalf("error = %v (%T), want *ResultShapeError", err, err)
			}
			if !strings.Contains(shape.Message, colFailureKind) {
				t.Errorf("message %q must name the missing column %q", shape.Message, colFailureKind)
			}
		})
	}
}

// Wire order decides between two failures-shaped tables, because the name reaches the SDK only
// through the TOC and a rule that needs it inherits the defect class "names decide nothing"
// exists to close. The engine emits exactly one failures set, so the tie is synthetic either
// way. Here the *second* candidate carries the name and the
// first must win.
func TestParseIngestCommandResult_WireOrderDecidesTheFailuresSet(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns,
			[]string{nilGUIDCell, nilGUIDCell, `0`, `true`, `null`, `null`}),
		table("Table_1", failureColumns,
			[]string{`"src://first"`, `"Other"`, `"first in wire order"`, `"Transient"`}),
		table(failuresTableName, failureColumns,
			[]string{`"src://named"`, `"BadRequest"`, `"carries the name"`, `"Permanent"`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("ParseIngestCommandResult: %v", err)
	}
	if len(got.Failures) != 1 {
		t.Fatalf("Failures = %+v, want exactly one set's rows", got.Failures)
	}
	if got.Failures[0].IngestionSourcePath != "src://first" {
		t.Errorf("bound %q, want %q: the first fingerprint match in wire order must win, and the "+
			"name must decide nothing", got.Failures[0].IngestionSourcePath, "src://first")
	}
}

// The engine writes HasErrors from the same failed_sources list it builds the
// failure rows from, so a tablet-bearing response with HasErrors true and no failure rows is
// unproducible. Reading it as a success means the failures binding was lost. Unlike the
// name-keyed rules, this gate reads only the primary's own cells, so it survives arbitrary
// corruption of every name and TOC cell in the response.
func TestParseIngestCommandResult_HasErrorsWithoutFailuresFailsTyped(t *testing.T) {
	realTablet := table("Table_0", ingestColumns,
		[]string{`"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`, `"c"`, `78950`, `true`, `null`, `null`})
	cases := map[string][]ResultTable{
		"no failures set at all": {realTablet},
		// The bound set exists but carries no rows: equally unproducible (a partial failure gets
		// one row per failed source) and equally a lost failure detail.
		"failures set with no rows": {realTablet, table("Table_1", failureColumns)},
	}
	for name, tables := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseIngestCommandResult(&QueryResult{Tables: tables})
			var parse *IngestCommandParseError
			if !errors.As(err, &parse) {
				t.Fatalf("error = %v (%T), want *IngestCommandParseError", err, err)
			}
			if !strings.Contains(parse.Message, colHasErrors) {
				t.Errorf("message %q must name the signal that fired (%q)", parse.Message, colHasErrors)
			}
		})
	}
}

// The other direction of the HasErrors gate: the engine's clean shape (one table, no failures set,
// HasErrors false) must not trip it.
func TestParseIngestCommandResult_HasErrorsFalseWithoutFailuresSucceeds(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns,
			[]string{`"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`, `"c"`, `78950`, `false`, `null`, `null`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("a clean ingest must not trip the HasErrors gate: %v", err)
	}
	if got.Outcome != IngestOutcomeSucceeded || got.HasErrors {
		t.Errorf("Outcome = %q with HasErrors %v, want Succeeded with false", got.Outcome, got.HasErrors)
	}
}

// A null in an informational column normalizes to the empty value rather than failing, so a
// malformed free-text cell cannot turn a partial failure into an error.
// A null FailureKind reports the explicit unknown state, never a guess.
func TestParseIngestCommandResult_NullFailureCellsNormalize(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns,
			[]string{`"a"`, `"c"`, `10`, `true`, `null`, `null`}),
		table("Failures", failureColumns, []string{`"src"`, `null`, `null`, `null`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("a null in a free-text cell must not fail the parse: %v", err)
	}
	f := got.Failures[0]
	if f.ErrorCode != "" || f.Details != "" || f.FailureKind != "" {
		t.Errorf("null informational cells = %+v, want empty strings", f)
	}
	if f.Kind() != FailureKindUnknown {
		t.Errorf("Kind() = %q, want %q", f.Kind(), FailureKindUnknown)
	}
	if got.Outcome != IngestOutcomePartiallyFailed {
		t.Errorf("Outcome = %q, want %q", got.Outcome, IngestOutcomePartiallyFailed)
	}
}

// --- the ingest parse reads cells strictly ---

// A structured value (a JSON object or array) in one of the four identity columns fails typed.
// The exported GetString hands a structured cell back as its raw JSON text, and reading the
// parse through it was a silent success: `{"corrupted":true}` is not the nil GUID, so a
// corrupted total-failure placeholder row read as a committed tablet and the outcome came back
// Succeeded. The engine cannot emit this shape, which is exactly why it needs a local test:
// on engine output a strict read and a lenient one agree everywhere.
func TestParseIngestCommandResult_StructuredIdentityCellFailsTyped(t *testing.T) {
	const realTablet = `"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`
	rows := map[string][]string{
		"TabletId":     {`{"corrupted":true}`, nilGUIDCell, `0`, `true`, `null`, `null`},
		"ContainerId":  {realTablet, `["c"]`, `10`, `false`, `null`, `null`},
		"RowsIngested": {realTablet, `"c"`, `{"n":10}`, `false`, `null`, `null`},
		"HasErrors":    {realTablet, `"c"`, `10`, `{"flag":true}`, `null`, `null`},
	}
	for col, row := range rows {
		t.Run(col, func(t *testing.T) {
			result := &QueryResult{Tables: []ResultTable{table("Table_0", ingestColumns, row)}}
			parsed, err := ParseIngestCommandResult(result)
			var parse *IngestCommandParseError
			if !errors.As(err, &parse) {
				t.Fatalf("parsed = %+v, error = %v (%T), want *IngestCommandParseError",
					parsed, err, err)
			}
			for _, want := range []string{"Table_0", "row 0", col, "structured value"} {
				if !strings.Contains(parse.Message, want) {
					t.Errorf("message %q should carry %q", parse.Message, want)
				}
			}
			if !errors.Is(err, ErrTypeMismatch) {
				t.Error("a structured cell where a scalar is declared is a type mismatch, " +
					"and the sentinel must stay matchable")
			}
			// And the whole management path refuses too, rather than handing back a result that
			// reads as a success.
			c := mockClient(t, v1Body(table("Table_0", ingestColumns, row)))
			if _, err := c.ExecuteMgmt(context.Background(), "db",
				`.ingest into table Events ("s3://b/f")`, nil); !errors.As(err, &parse) {
				t.Fatalf("ExecuteMgmt error = %v (%T), want *IngestCommandParseError", err, err)
			}
		})
	}
}

// A row shorter than its table's column list fails typed, in the primary and in the failures
// set. The exported accessors resolve a cell past the end of a short row as null and the parse
// then normalized it, so a failures row truncated after two cells read as one failure with an
// empty ErrorCode, Details and FailureKind: it still counted for the HasErrors cross-check while
// the detail it was supposed to carry was gone. Refusing keeps the loss loud.
func TestParseIngestCommandResult_ShortRowFailsTyped(t *testing.T) {
	const realTablet = `"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`
	cases := map[string][]ResultTable{
		"failures row": {
			table("Table_0", ingestColumns, []string{realTablet, `"c"`, `78950`, `true`, `2`, `0`}),
			// Two cells for four columns. The primary claims errors, so the HasErrors gate is what
			// the truncated row used to satisfy on its way to reporting PartiallyFailed.
			table("Table_1", failureColumns, []string{`"src://a"`, `"BadRequest"`}),
		},
		"primary row": {
			table("Table_0", ingestColumns, []string{realTablet, `"c"`, `78950`}),
		},
		// The DISCRIMINATING case (panel P3): a placeholder row complete for every column the
		// parse reads (indices 0-3) and truncated only behind them (the totals, which are read
		// on the first TABLET row only, and a placeholder is not one). A lazy per-cell check
		// parses this as Failed and raises the ingest error; only the eager width check refuses.
		"primary row truncated behind the reads": {
			table("Table_0", ingestColumns, []string{nilGUIDCell, nilGUIDCell, `0`, `true`}),
			table("Table_1", failureColumns, []string{`"src://a"`, `"BadRequest"`, `"broken"`, `"Permanent"`}),
		},
	}
	for name, tables := range cases {
		t.Run(name, func(t *testing.T) {
			parsed, err := ParseIngestCommandResult(&QueryResult{Tables: tables})
			var parse *IngestCommandParseError
			if !errors.As(err, &parse) {
				t.Fatalf("parsed = %+v, error = %v (%T), want *IngestCommandParseError",
					parsed, err, err)
			}
			if !strings.Contains(parse.Message, "shorter than its column list") {
				t.Errorf("message %q should say the row is shorter than its column list",
					parse.Message)
			}
			if !strings.Contains(parse.Message, "row 0") {
				t.Errorf("message %q should locate the row", parse.Message)
			}
		})
	}
}

// A structured value in one of the informational failures columns fails typed. Nulls normalize
// there (the test above pins it), but normalizing is about a value the engine can send,
// not about a shape: `str(object)` in an ErrorCode is a fabricated code, and in Details it is a
// blob presented to a human as the engine's explanation.
func TestParseIngestCommandResult_StructuredInformationalCellFailsTyped(t *testing.T) {
	const realTablet = `"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`
	structured := `{"nested":["diagnostic"]}`
	for _, col := range failureColumns {
		t.Run(col, func(t *testing.T) {
			row := []string{`"src://a"`, `"BadRequest"`, `"parse error"`, `"Permanent"`}
			row[indexOfStr(failureColumns, col)] = structured
			result := &QueryResult{Tables: []ResultTable{
				table("Table_0", ingestColumns,
					[]string{realTablet, `"c"`, `78950`, `true`, `2`, `0`}),
				table("Table_1", failureColumns, row),
			}}
			parsed, err := ParseIngestCommandResult(result)
			var parse *IngestCommandParseError
			if !errors.As(err, &parse) {
				t.Fatalf("parsed = %+v, error = %v (%T), want *IngestCommandParseError",
					parsed, err, err)
			}
			for _, want := range []string{"Table_1", "row 0", col, "structured value"} {
				if !strings.Contains(parse.Message, want) {
					t.Errorf("message %q should carry %q", parse.Message, want)
				}
			}
		})
	}
}

// A whole-command total that is present but cannot be read fails typed instead of reporting
// "not reported". Absence and unreadability are different facts, and only absence is safe to
// report as a missing total: mapping both onto nil hides a corrupted cell behind a legitimate
// engine state.
func TestParseIngestCommandResult_UnreadableTotalsCellFailsTyped(t *testing.T) {
	const realTablet = `"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`
	for name, cell := range map[string]string{
		"structured":  `{"skipped":7}`,
		"non-numeric": `"seven"`,
		// A quoted number refuses too, which the non-numeric string above does not
		// discriminate; and a float is not truncated, integral value or not.
		"quoted number":  `"7"`,
		"float":          `7.5`,
		"integral float": `7.0`,
		"boolean":        `true`,
	} {
		t.Run(name, func(t *testing.T) {
			result := &QueryResult{Tables: []ResultTable{
				table("Table_0", ingestColumns,
					[]string{realTablet, `"c"`, `10`, `false`, cell, `null`}),
			}}
			parsed, err := ParseIngestCommandResult(result)
			var parse *IngestCommandParseError
			if !errors.As(err, &parse) {
				t.Fatalf("parsed = %+v, error = %v (%T), want *IngestCommandParseError",
					parsed, err, err)
			}
			for _, want := range []string{"Table_0", "row 0", colRecordsSkipped} {
				if !strings.Contains(parse.Message, want) {
					t.Errorf("message %q should locate the bad cell (%q)", parse.Message, want)
				}
			}
			if !errors.Is(err, ErrTypeMismatch) {
				t.Error("the underlying cell error must stay matchable")
			}
		})
	}
}

// The other side of that rule, and the negative the strict reads must not break: an engine
// build that does not report the whole-command totals leaves the columns out of its schema,
// and a build that reports them writes JSON null on the rows that carry no total. Both still
// mean "not reported", and neither is a refusal.
func TestParseIngestCommandResult_UnreportedTotalsStayNotReported(t *testing.T) {
	const realTablet = `"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`
	cases := map[string]ResultTable{
		"columns absent from the schema": table("Table_0",
			[]string{colTabletID, colContainerID, colRowsIngested, colHasErrors},
			[]string{realTablet, `"c"`, `10`, `false`}),
		"columns present, cells null": table("Table_0", ingestColumns,
			[]string{realTablet, `"c"`, `10`, `false`, `null`, `null`}),
	}
	for name, primary := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := ParseIngestCommandResult(&QueryResult{
				Tables: []ResultTable{primary},
			})
			if err != nil {
				t.Fatalf("an unreported total is not a broken response: %v", err)
			}
			if got == nil || len(got.Tablets) != 1 {
				t.Fatalf("parsed = %+v, want the one committed tablet", got)
			}
			if got.RecordsSkipped != nil || got.RecordsRecovered != nil {
				t.Errorf("totals = %v/%v, want nil/nil (not reported)",
					got.RecordsSkipped, got.RecordsRecovered)
			}
			if got.Outcome != IngestOutcomeSucceeded {
				t.Errorf("Outcome = %q, want %q", got.Outcome, IngestOutcomeSucceeded)
			}
		})
	}
}

// --- scalar cells are type-strict ---

// A scalar of the wrong JSON type fails typed, in every column the parse reads. The corpus pins
// two cells of this matrix (a numeric TabletId and a numeric Details); the rest follow from the
// type rule and are pinned here, because the engine cannot emit any of them.
//
// The numeric TabletId is the silent-success cell: decodeString used to fall back to the cell's
// wire text, so the JSON number 0 read as the tablet id "0", which is neither the nil GUID nor
// blank - so a total-failure placeholder row read as a committed tablet and the raise vanished.
// The quoted count and the float are the fabricating pair: both used to produce a total the
// response never carried.
func TestParseIngestCommandResult_WronglyTypedScalarCellFailsTyped(t *testing.T) {
	const realTablet = `"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`
	primaryRows := map[string][]string{
		// String columns: JSON strings only.
		"TabletId numeric":    {`0`, nilGUIDCell, `0`, `true`, `null`, `null`},
		"TabletId boolean":    {`true`, nilGUIDCell, `0`, `true`, `null`, `null`},
		"ContainerId numeric": {realTablet, `7`, `10`, `false`, `null`, `null`},
		// Count columns: integral JSON numbers only.
		"RowsIngested quoted":  {realTablet, `"c"`, `"10"`, `false`, `null`, `null`},
		"RowsIngested float":   {realTablet, `"c"`, `10.5`, `false`, `null`, `null`},
		"RowsIngested 10.0":    {realTablet, `"c"`, `10.0`, `false`, `null`, `null`},
		"RowsIngested boolean": {realTablet, `"c"`, `true`, `false`, `null`, `null`},
		// HasErrors: JSON booleans only.
		"HasErrors true":    {realTablet, `"c"`, `10`, `"true"`, `null`, `null`},
		"HasErrors TRUE":    {realTablet, `"c"`, `10`, `"TRUE"`, `null`, `null`},
		"HasErrors numeric": {realTablet, `"c"`, `10`, `1`, `null`, `null`},
	}
	for name, row := range primaryRows {
		t.Run("primary/"+name, func(t *testing.T) {
			// The failures table is here so the HasErrors gate cannot stand in for the type rule.
			// Without it, a coerced TabletId ("0" from the JSON number 0) reads as a committed
			// tablet beside HasErrors true and refuses through that gate instead, so the test would
			// pass whether or not the type rule exists. It cannot mask what this test
			// discriminates: the failures schema carries no identity column, so a coerced primary
			// cell reports PartiallyFailed rather than refusing.
			result := &QueryResult{Tables: []ResultTable{
				table("Table_0", ingestColumns, row),
				table("Table_1", failureColumns,
					[]string{`"src://a"`, `"BadRequest"`, `"parse error"`, `"Permanent"`}),
			}}
			parsed, err := ParseIngestCommandResult(result)
			var parse *IngestCommandParseError
			if !errors.As(err, &parse) {
				t.Fatalf("parsed = %+v, error = %v (%T), want *IngestCommandParseError",
					parsed, err, err)
			}
			if !errors.Is(err, ErrTypeMismatch) {
				t.Error("a scalar of the wrong type is a type mismatch, and the sentinel must " +
					"stay matchable")
			}
			for _, want := range []string{"Table_0", "row 0"} {
				if !strings.Contains(parse.Message, want) {
					t.Errorf("message %q should carry %q", parse.Message, want)
				}
			}
		})
	}

	// The same rule in the failures set, where the columns decide nothing: a numeric Details is
	// the corpus fixture, and a null there still normalizes (pinned by
	// TestParseIngestCommandResult_NullFailureCellsNormalize).
	for _, col := range failureColumns {
		t.Run("failures/"+col, func(t *testing.T) {
			row := []string{`"src://a"`, `"BadRequest"`, `"parse error"`, `"Permanent"`}
			row[indexOfStr(failureColumns, col)] = `1048576`
			result := &QueryResult{Tables: []ResultTable{
				table("Table_0", ingestColumns,
					[]string{realTablet, `"c"`, `78950`, `true`, `2`, `0`}),
				table("Table_1", failureColumns, row),
			}}
			parsed, err := ParseIngestCommandResult(result)
			var parse *IngestCommandParseError
			if !errors.As(err, &parse) {
				t.Fatalf("parsed = %+v, error = %v (%T), want *IngestCommandParseError",
					parsed, err, err)
			}
			for _, want := range []string{"Table_1", "row 0", col} {
				if !strings.Contains(parse.Message, want) {
					t.Errorf("message %q should carry %q", parse.Message, want)
				}
			}
		})
	}
}

// The negative of the rule above, which a refusal test cannot give: the types the engine really
// writes still parse. Worth its own test, because "refuse every scalar" also passes every
// refusal case.
func TestParseIngestCommandResult_EngineScalarTypesStillParse(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns,
			[]string{`"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`, `"c"`, `78950`, `true`, `2`, `0`},
			[]string{`"0d9e8f7a-6b5c-4d3e-8f2a-1b0c9d8e7f6a"`, `"c"`, `0`, `false`, `null`, `null`}),
		table("Table_1", failureColumns,
			[]string{`"src://a"`, `"BadRequest"`, `"parse error"`, `"Permanent"`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("the engine's own scalar types must parse: %v", err)
	}
	if len(got.Tablets) != 2 {
		t.Fatalf("Tablets = %+v, want 2", got.Tablets)
	}
	if got.Tablets[0].RowsIngested != 78950 || got.Tablets[1].RowsIngested != 0 {
		t.Errorf("RowsIngested = %d/%d, want 78950/0 (0 is a count, not 'absent')",
			got.Tablets[0].RowsIngested, got.Tablets[1].RowsIngested)
	}
	if !got.HasErrors {
		t.Error("HasErrors = false, want true from the JSON boolean")
	}
	if got.RecordsSkipped == nil || *got.RecordsSkipped != 2 {
		t.Errorf("RecordsSkipped = %v, want 2", got.RecordsSkipped)
	}
	if got.RecordsRecovered == nil || *got.RecordsRecovered != 0 {
		t.Errorf("RecordsRecovered = %v, want 0 (a reported zero, not 'not reported')",
			got.RecordsRecovered)
	}
	if got.Outcome != IngestOutcomePartiallyFailed {
		t.Errorf("Outcome = %q, want %q", got.Outcome, IngestOutcomePartiallyFailed)
	}
}

// A row longer than its column list is tolerated, in either bound table. The extra cells
// are unreachable by name, so ignoring them changes nothing a caller can observe, and refusing
// them would make the parse stricter than the engine's contract for no gain. This is the
// deliberate counterpart of the short-row refusal, so the pair is what the test asserts: the
// outcome and the failure content must be exactly the un-padded ones.
func TestParseIngestCommandResult_LongRowIsTolerated(t *testing.T) {
	const realTablet = `"5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"`
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns, []string{
			realTablet, `"c"`, `78950`, `true`, `2`, `0`, `"ignored"`, `{"also":"ignored"}`}),
		table("Table_1", failureColumns, []string{
			`"src://a"`, `"BadRequest"`, `"parse error"`, `"Permanent"`, `"ignored-extra-cell"`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("extra trailing cells are ignored, not refused: %v", err)
	}
	if len(got.Tablets) != 1 || got.Tablets[0].RowsIngested != 78950 {
		t.Fatalf("Tablets = %+v, want the one tablet with 78950 rows", got.Tablets)
	}
	if len(got.Failures) != 1 {
		t.Fatalf("Failures = %+v, want 1", got.Failures)
	}
	// The failure content is intact, not just "the parse did not refuse".
	f := got.Failures[0]
	if f.IngestionSourcePath != "src://a" || f.ErrorCode != "BadRequest" ||
		f.Details != "parse error" || f.Kind() != FailureKindPermanent {
		t.Errorf("Failures[0] = %+v, want the un-padded row's content", f)
	}
	if got.Outcome != IngestOutcomePartiallyFailed {
		t.Errorf("Outcome = %q, want %q", got.Outcome, IngestOutcomePartiallyFailed)
	}
}

// The sentinel comparison is exact on the canonical hyphenated spelling. A braced, 32-digit
// or parenthesized nil GUID is an ordinary non-nil id, like any other string the engine never
// writes, so the row carrying one is a committed tablet. Parsing the cell as a GUID and comparing
// against the empty one would read all three as the placeholder: louder, but a parity break with
// the other SDKs.
func TestParseIngestCommandResult_NonCanonicalNilGUIDSpellingsAreOrdinaryIDs(t *testing.T) {
	for _, spelling := range []string{
		"{00000000-0000-0000-0000-000000000000}",
		"00000000000000000000000000000000",
		"(00000000-0000-0000-0000-000000000000)",
	} {
		t.Run(spelling, func(t *testing.T) {
			result := &QueryResult{Tables: []ResultTable{
				table("Table_0", ingestColumns,
					[]string{jsonQuote(spelling), `"c"`, `0`, `true`, `null`, `null`}),
				table("Table_1", failureColumns,
					[]string{`"src://a"`, `"BadRequest"`, `"parse error"`, `"Permanent"`}),
			}}
			got, err := ParseIngestCommandResult(result)
			if err != nil {
				t.Fatalf("a non-canonical spelling is an ordinary id, not a refusal: %v", err)
			}
			if len(got.Tablets) != 1 || got.Tablets[0].TabletID != spelling {
				t.Fatalf("Tablets = %+v, want one tablet with id %q", got.Tablets, spelling)
			}
			// A committed tablet beside a failure row: PartiallyFailed, which does not raise.
			if got.Outcome != IngestOutcomePartiallyFailed {
				t.Errorf("Outcome = %q, want %q", got.Outcome, IngestOutcomePartiallyFailed)
			}
		})
	}

	// The rule narrowed, it did not disappear: the canonical spelling, Unicode-trimmed, is still
	// the placeholder.
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns,
			[]string{`" 00000000-0000-0000-0000-000000000000 "`, `"c"`, `0`, `true`,
				`null`, `null`}),
	}}
	got, err := ParseIngestCommandResult(result)
	if err != nil {
		t.Fatalf("the canonical spelling is still the placeholder: %v", err)
	}
	if len(got.Tablets) != 0 || got.Outcome != IngestOutcomeFailed {
		t.Errorf("parsed = %+v, want no tablet and %q", got, IngestOutcomeFailed)
	}
}

// The typed error is also a member of the management-error family: a caller that catches
// *QueryError for a failed management command also catches a failed ingest.
func TestIngestCommandError_IsAlsoAManagementError(t *testing.T) {
	result := &QueryResult{Tables: []ResultTable{
		table("Table_0", ingestColumns,
			[]string{nilGUIDCell, nilGUIDCell, `0`, `true`, `null`, `null`}),
		table("Failures", failureColumns,
			[]string{`"s3://bucket/f.json"`, `"BadRequest"`, `"corrupt"`, `"Permanent"`}),
	}}
	err := assertNoIngestCommandFailure(result)
	var ice *IngestCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("error = %v (%T), want *IngestCommandError", err, err)
	}
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatal("the ingest error must also match *QueryError")
	}
	if qe.StatusCode != 200 {
		t.Errorf("StatusCode = %d, want 200 for an in-band failure", qe.StatusCode)
	}
	// One line per failure, carrying path, code, kind and details.
	line := "  s3://bucket/f.json: BadRequest (Permanent): corrupt"
	if !strings.Contains(ice.Error(), line) {
		t.Errorf("message %q should contain %q", ice.Error(), line)
	}
}

// --- TOC enrichment ---

func TestEnrichV1TablesFromTOC_NoTOCLeavesTablesUnchanged(t *testing.T) {
	tables := []ResultTable{
		table("Table_0", ingestColumns, []string{`"a"`, `"c"`, `1`, `false`, `null`, `null`}),
	}
	enrichV1TablesFromTOC(tables)
	if tables[0].TableName != "Table_0" || tables[0].TableKind != "" {
		t.Errorf("table = %q/%q, want it untouched", tables[0].TableName, tables[0].TableKind)
	}
}

func TestEnrichV1TablesFromTOC_BackfillsNamesAndKinds(t *testing.T) {
	tables := []ResultTable{
		table("Table_0", []string{"X"}, []string{`1`}),
		table("Table_1", []string{"Y"}, []string{`2`}),
		table("Table_2", []string{"TableId", "Key", "Value"}, []string{`-1`, `"k"`, `"v"`}),
		table("Table_3", tocColumns,
			[]string{`0`, `"QueryResult"`, `"PrimaryResult"`, `"id-0"`, `""`},
			[]string{`1`, `"QueryResult"`, `"PrimaryResult"`, `"id-1"`, `"Failures"`},
			[]string{`2`, `"QueryProperties"`, `"@ExtendedProperties"`, `"id-2"`, `""`},
			// Out-of-range ordinal: skipped, not a panic and not a rename of anything.
			[]string{`99`, `"QueryResult"`, `"PrimaryResult"`, `"id-9"`, `"Nope"`},
			// Unusable ordinal: skipped rather than silently retargeted at table 0.
			[]string{`null`, `"QueryResult"`, `"PrimaryResult"`, `"id-x"`, `"AlsoNope"`},
		),
	}
	enrichV1TablesFromTOC(tables)

	if tables[0].TableName != "Table_0" {
		t.Errorf("empty PrettyName must not rename: %q", tables[0].TableName)
	}
	if tables[1].TableName != "Failures" {
		t.Errorf("tables[1] name = %q, want %q", tables[1].TableName, "Failures")
	}
	if tables[0].TableKind != TableKindPrimaryResult ||
		tables[1].TableKind != TableKindPrimaryResult {
		t.Errorf("QueryResult kinds = %q/%q, want PrimaryResult",
			tables[0].TableKind, tables[1].TableKind)
	}
	if tables[2].TableKind != TableKindQueryProperties {
		t.Errorf("tables[2] kind = %q, want QueryProperties", tables[2].TableKind)
	}
	if tables[3].TableKind != TableKindTableOfContents {
		t.Errorf("TOC kind = %q, want TableOfContents", tables[3].TableKind)
	}

	// Only the QueryResult-kinded tables are primaries, in ordinal order, and every table
	// stays reachable by name.
	result := &QueryResult{Tables: tables}
	primaries := result.PrimaryResults()
	if len(primaries) != 2 {
		t.Fatalf("PrimaryResults = %d, want 2", len(primaries))
	}
	if primaries[0].Name() != "Table_0" || primaries[1].Name() != "Failures" {
		t.Errorf("primaries = %q/%q, want Table_0/Failures",
			primaries[0].Name(), primaries[1].Name())
	}
	if _, err := result.GetTable("Table_3"); err != nil {
		t.Errorf("the TOC must stay reachable by name: %v", err)
	}
}

// The TOC is found by column signature, and the last matching table wins: a user table that
// coincidentally carries those five columns cannot displace the real TOC, which the gateway
// always writes last.
func TestFindV1TOCIndex_LastMatchWins(t *testing.T) {
	tables := []ResultTable{
		table("Table_0", tocColumns),
		table("Table_1", []string{"X"}),
		table("Table_2", tocColumns),
	}
	if got := findV1TOCIndex(tables); got != 2 {
		t.Errorf("findV1TOCIndex = %d, want 2", got)
	}
	shuffled := []string{"PrettyName", "Id", "Name", "Kind", "Ordinal"}
	if !isV1TOCSchema(table("T", shuffled).Columns) {
		t.Error("the TOC signature must match order-insensitively")
	}
	if isV1TOCSchema(table("T", []string{"Ordinal", "Kind", "Name", "Id"}).Columns) {
		t.Error("a table missing PrettyName is not a TOC")
	}
}

// The TOC is matched by CONTAINING the five signature columns, not by exact
// column-set equality. The gateway adding a column is a non-breaking change on its side, and
// demanding equality turned it into a silent loss of name resolution — which restores the
// silent-success bug, because a `Failures` set that never gets its name populates nothing.
// The last-position rule does the anti-collision work equality was supposed to buy.
func TestEnrichV1TablesFromTOC_ExtraTOCColumnStillResolvesTheName(t *testing.T) {
	widened := append(append([]string{}, tocColumns...), "IsSecondary")
	tables := []ResultTable{
		table("Table_0", ingestColumns,
			[]string{nilGUIDCell, nilGUIDCell, `0`, `true`, `null`, `null`}),
		table("Table_1", failureColumns,
			[]string{`"src"`, `"BadRequest"`, `"corrupt"`, `"Permanent"`}),
		table("Table_2", widened,
			[]string{`0`, `"QueryResult"`, `"PrimaryResult"`, `"id-0"`, `""`, `false`},
			[]string{`1`, `"QueryResult"`, `"PrimaryResult"`, `"id-1"`, `"Failures"`, `true`}),
	}
	if got := findV1TOCIndex(tables); got != 2 {
		t.Fatalf("findV1TOCIndex = %d, want 2: a sixth column must not disqualify the TOC", got)
	}
	enrichV1TablesFromTOC(tables)
	result := &QueryResult{Tables: tables}
	if _, err := result.GetTable("Failures"); err != nil {
		t.Fatalf("the widened TOC must still resolve the Failures name: %v", err)
	}
	// And the failure detail therefore still reaches the typed error.
	err := assertNoIngestCommandFailure(result)
	var ice *IngestCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("error = %v (%T), want *IngestCommandError", err, err)
	}
	if len(ice.Failures()) != 1 {
		t.Errorf("error carries %d failure(s), want 1", len(ice.Failures()))
	}
}

// The in-band status guard of management commands runs BEFORE TOC enrichment. The guard
// selects the status table by name and enrichment overwrites TableName from PrettyName, so
// enriching first lets a crafted TOC rename @QueryStatus out from under the guard and swallow
// an in-band error, the one channel that still reports every other failed management
// command.
func TestExecuteMgmt_InBandErrorGuardRunsBeforeTOCEnrichment(t *testing.T) {
	statusTable := table("@QueryStatus",
		[]string{"Timestamp", "Severity", "SeverityName", "StatusCode", "StatusDescription"},
		[]string{`"2026-08-24T09:15:00.0000000Z"`, `1`, `"Error"`, `1`,
			`"Bad request: entity resolution error: table 'DoesNotExist' not found"`})
	// A TOC whose only row targets the status table's index with a non-empty PrettyName.
	craftedTOC := table("Table_1", tocColumns,
		[]string{`0`, `"QueryResult"`, `"PrimaryResult"`, `"id-0"`, `"Harmless"`})

	c := mockClient(t, v1Body(statusTable, craftedTOC))
	_, err := c.ExecuteMgmt(context.Background(), "db", ".drop table DoesNotExist", nil)
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("error = %v (%T), want the in-band *QueryError", err, err)
	}
	if !strings.Contains(qe.Message, "table 'DoesNotExist' not found") {
		t.Errorf("message %q should carry the StatusDescription", qe.Message)
	}

	// The crafted TOC really would rename the status table, so the assertion above is not
	// vacuous: it passes only because the guard runs first.
	renamed := []ResultTable{statusTable, craftedTOC}
	enrichV1TablesFromTOC(renamed)
	if renamed[0].TableName != "Harmless" {
		t.Fatalf("the crafted TOC no longer renames the status table (%q); "+
			"this test can no longer detect enrichment running first", renamed[0].TableName)
	}
}
