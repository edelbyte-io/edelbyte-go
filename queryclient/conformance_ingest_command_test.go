package queryclient

// Conformance tests QUERY-22..29: the typed `.ingest into table` outcome.
// Every expectation is read from conformance/manifest.json — the command sent, the outcome,
// the tablets, the whole-command totals, the nil-GUID placeholder row and the typed failures.
// Only the HTTP transport is mocked; the real client, TOC enrichment, guard and parser run.
//
// Outcome and retry decisions are never derived from the Details text;
// `details` is read from the manifest only to assert how the error message is built.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"go.edelbyte.io/sdk/internal/wire"
)

// mgmtOutcomeExp is the manifest's `mgmtError` / `mgmtStatus` block.
type mgmtOutcomeExp struct {
	Raises          bool   `json:"raises"`
	MessageIncludes string `json:"messageIncludes"`
}

// ingestCommandExp is the manifest's `ingestCommand` block.
type ingestCommandExp struct {
	Raises bool `json:"raises"`
	// RaiseKind is "parse" when the scenario expects the typed parse refusal rather than the
	// typed ingest-command error; empty otherwise.
	RaiseKind string `json:"raiseKind"`
	// MessageIncludes lists the substrings a refusal message must carry. Only set on scenarios
	// that refuse, where there is no outcome to assert.
	MessageIncludes  []string         `json:"messageIncludes"`
	Outcome          string           `json:"outcome"`
	HasErrors        bool             `json:"hasErrors"`
	Tablets          []tabletExp      `json:"tablets"`
	PlaceholderRow   *tabletExp       `json:"placeholderRow"`
	RecordsSkipped   *cellExpectation `json:"recordsSkipped"`
	RecordsRecovered *cellExpectation `json:"recordsRecovered"`
	Failures         []failureExp     `json:"failures"`
}

// tabletExp is a manifest tablet entry, and also the `placeholderRow` block: the nil-GUID row
// the engine writes when nothing committed carries the same three columns, which is the point
// — it looks exactly like a tablet and must not be reported as one.
type tabletExp struct {
	TabletID     string `json:"tabletId"`
	ContainerID  string `json:"containerId"`
	RowsIngested int64  `json:"rowsIngested"`
}

type failureExp struct {
	IngestionSourcePath string `json:"ingestionSourcePath"`
	ErrorCode           string `json:"errorCode"`
	FailureKind         string `json:"failureKind"`
	WholeCommand        bool   `json:"wholeCommand"`
	Details             string `json:"details"`
}

// mgmtScenario loads a management scenario and runs its manifest command through
// ExecuteMgmt against the scenario's fixture bytes.
func mgmtScenario(t *testing.T, key string) (parityScenario, *QueryResult, error) {
	t.Helper()
	dir := findConformanceDir(t)
	sc := loadParityManifest(t, dir).Query[key]
	if sc.Fixture == "" {
		t.Fatalf("manifest query.%s missing", key)
	}
	if sc.Request.Csl == "" {
		t.Fatalf("manifest query.%s.request.csl missing", key)
	}
	c := mockClient(t, loadFixture(t, dir, sc.Fixture))
	result, err := c.ExecuteMgmt(context.Background(), "db", sc.Request.Csl, nil)
	return sc, result, err
}

// ingestScenario is mgmtScenario for a scenario that must carry an `ingestCommand` block.
func ingestScenario(t *testing.T, key string) (parityScenario, *QueryResult, error) {
	t.Helper()
	sc, result, err := mgmtScenario(t, key)
	if sc.IngestCommand == nil {
		t.Fatalf("manifest query.%s.ingestCommand missing", key)
	}
	return sc, result, err
}

// v1TablesFromFixture decodes a /v1/rest/mgmt fixture body into raw tables.
//
// Needed because the total-failure guard raises on the zero-tablet fixtures instead of handing a
// result back, so the manifest's `placeholderRow` claim about what the response contains
// cannot be checked through ExecuteMgmt's return value. The tables then go through the real
// enrichment and primary-resolution code, only skipping the guard.
func v1TablesFromFixture(t *testing.T, body []byte) []ResultTable {
	t.Helper()
	var resp wire.ManagementResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode v1 fixture: %v", err)
	}
	return tablesFromWire(resp.Tables)
}

// ingestPrimaryOf resolves the ingest primary the way the parser does: through
// resolveIngestTables, from the per-table column-name sets and wire order alone, never through
// a result-set name or a primary-result classification. Returns nil when the
// response is not ingest-shaped.
func ingestPrimaryOf(t *testing.T, result *QueryResult) *Table {
	t.Helper()
	columnSets := make([]columnNameSet, len(result.Tables))
	for i := range result.Tables {
		columnSets[i] = newColumnNameSet(columnNamesOf(result.Tables[i].Columns))
	}
	idx := resolveIngestTables(columnSets).ingest
	if idx == absentTable {
		return nil
	}
	return newTable(result.Tables[idx])
}

// assertIngestCommandResult checks a parsed result against the manifest, field by field.
func assertIngestCommandResult(t *testing.T, got *IngestCommandResult, exp *ingestCommandExp) {
	t.Helper()
	if got == nil {
		t.Fatal("no typed ingest result: an ingest response must parse to one, never to nil")
	}
	if string(got.Outcome) != exp.Outcome {
		t.Errorf("Outcome = %q, want %q", got.Outcome, exp.Outcome)
	}
	if got.HasErrors != exp.HasErrors {
		t.Errorf("HasErrors = %v, want %v", got.HasErrors, exp.HasErrors)
	}
	assertNullableLong(t, "RecordsSkipped", got.RecordsSkipped, exp.RecordsSkipped)
	assertNullableLong(t, "RecordsRecovered", got.RecordsRecovered, exp.RecordsRecovered)
	assertTablets(t, got.Tablets, exp.Tablets)
	assertFailures(t, got.Failures, exp.Failures)
}

// assertPlaceholderRow checks the manifest's `placeholderRow` block on a
// zero-tablet fixture: the response really does carry that row in its ingest primary, with the
// nil GUID in both id columns, and it is not reported as a tablet. Asserting only "no tablets"
// would pass against a parser that dropped the row for the wrong reason (its row count, or its
// RowsIngested of 0); this pins that the row is there and that the nil GUID is what excludes
// it. No honest fixture can separate those rules on its own, because the engine never mixes a
// sentinel row with real tablets; the local sentinel test in ingest_command_result_test.go
// covers that half.
func assertPlaceholderRow(t *testing.T, sc parityScenario, got *IngestCommandResult) {
	t.Helper()
	exp := sc.IngestCommand.PlaceholderRow
	if exp == nil {
		t.Fatalf("manifest entry for %q is missing ingestCommand.placeholderRow", sc.Fixture)
	}
	dir := findConformanceDir(t)
	tables := v1TablesFromFixture(t, loadFixture(t, dir, sc.Fixture))
	enrichV1TablesFromTOC(tables)
	primary := ingestPrimaryOf(t, &QueryResult{Tables: tables})
	if primary == nil {
		t.Fatalf("fixture %q resolves no ingest primary result", sc.Fixture)
	}

	found := false
	for i := 0; i < primary.RowCount(); i++ {
		row := primary.Row(i)
		tabletID, err := row.GetString(colTabletID)
		if err != nil {
			t.Fatalf("primary row %d: read %s: %v", i, colTabletID, err)
		}
		if tabletID == nil || *tabletID != exp.TabletID {
			continue
		}
		found = true
		containerID, err := row.GetString(colContainerID)
		if err != nil {
			t.Fatalf("primary row %d: read %s: %v", i, colContainerID, err)
		}
		if containerID == nil || *containerID != exp.ContainerID {
			t.Errorf("placeholder row %s = %v, want %q", colContainerID, containerID, exp.ContainerID)
		}
		rows, err := row.GetLong(colRowsIngested)
		if err != nil {
			t.Fatalf("primary row %d: read %s: %v", i, colRowsIngested, err)
		}
		if rows == nil || *rows != exp.RowsIngested {
			t.Errorf("placeholder row %s = %v, want %d", colRowsIngested, rows, exp.RowsIngested)
		}
	}
	if !found {
		t.Errorf("fixture %q carries no primary row with %s %q; the manifest says it should",
			sc.Fixture, colTabletID, exp.TabletID)
	}
	for _, tablet := range got.Tablets {
		if tablet.TabletID == exp.TabletID {
			t.Errorf("the placeholder row was reported as a tablet: %+v", tablet)
		}
	}
}

func assertTablets(t *testing.T, got []IngestTablet, exp []tabletExp) {
	t.Helper()
	if len(got) != len(exp) {
		t.Fatalf("Tablets length = %d, want %d (%+v)", len(got), len(exp), got)
	}
	for i, want := range exp {
		if got[i].TabletID != want.TabletID {
			t.Errorf("Tablets[%d].TabletID = %q, want %q", i, got[i].TabletID, want.TabletID)
		}
		if got[i].ContainerID != want.ContainerID {
			t.Errorf("Tablets[%d].ContainerID = %q, want %q", i, got[i].ContainerID, want.ContainerID)
		}
		if got[i].RowsIngested != want.RowsIngested {
			t.Errorf("Tablets[%d].RowsIngested = %d, want %d",
				i, got[i].RowsIngested, want.RowsIngested)
		}
	}
}

func assertFailures(t *testing.T, got []IngestFailure, exp []failureExp) {
	t.Helper()
	if len(got) != len(exp) {
		t.Fatalf("Failures length = %d, want %d (%+v)", len(got), len(exp), got)
	}
	for i, want := range exp {
		if got[i].IngestionSourcePath != want.IngestionSourcePath {
			t.Errorf("Failures[%d].IngestionSourcePath = %q, want %q",
				i, got[i].IngestionSourcePath, want.IngestionSourcePath)
		}
		if got[i].ErrorCode != want.ErrorCode {
			t.Errorf("Failures[%d].ErrorCode = %q, want %q", i, got[i].ErrorCode, want.ErrorCode)
		}
		if got[i].FailureKind != want.FailureKind {
			t.Errorf("Failures[%d].FailureKind = %q, want %q (raw engine value must survive)",
				i, got[i].FailureKind, want.FailureKind)
		}
		// The normalized kind must agree with the engine's classification without anyone
		// reading Details. The manifest's failureKind doubles as the expected normalized
		// value because FailureKind's constants are exactly the engine's strings.
		if wantKind := FailureKind(want.FailureKind); got[i].Kind() != wantKind {
			t.Errorf("Failures[%d].Kind() = %q, want %q", i, got[i].Kind(), wantKind)
		}
		if got[i].WholeCommand() != want.WholeCommand {
			t.Errorf("Failures[%d].WholeCommand() = %v, want %v",
				i, got[i].WholeCommand(), want.WholeCommand)
		}
		if got[i].Details != want.Details {
			t.Errorf("Failures[%d].Details = %q, want %q", i, got[i].Details, want.Details)
		}
	}
}

// assertNullableLong checks a whole-command total against a manifest cell expectation
// ({"type":"long","value":N} or {"type":"null"}). A reported 0 is a value, not a null.
func assertNullableLong(t *testing.T, label string, got *int64, exp *cellExpectation) {
	t.Helper()
	if exp == nil {
		return
	}
	switch exp.Type {
	case "null":
		if got != nil {
			t.Errorf("%s = %d, want null", label, *got)
		}
	case "long":
		var want int64
		if v, ok := exp.Value.(float64); ok {
			want = int64(v)
		}
		if got == nil {
			t.Errorf("%s = null, want %d", label, want)
			return
		}
		if *got != want {
			t.Errorf("%s = %d, want %d", label, *got, want)
		}
	default:
		t.Errorf("%s: unsupported manifest cell type %q", label, exp.Type)
	}
}

// assertRaisedIngestError asserts the total-failure error: it is the typed ingest error, it carries
// the parsed result, and its message names every failure.
func assertRaisedIngestError(t *testing.T, err error, exp *ingestCommandExp) *IngestCommandResult {
	t.Helper()
	if err == nil {
		t.Fatal("a totally failed ingest must not return normally")
	}
	var ice *IngestCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("error = %v (%T), want *IngestCommandError", err, err)
	}
	for _, f := range exp.Failures {
		if !strings.Contains(ice.Error(), f.Details) {
			t.Errorf("error message %q is missing the Details of %q", ice.Error(), f.IngestionSourcePath)
		}
	}
	if len(ice.Failures()) != len(exp.Failures) {
		t.Errorf("error carries %d failure(s), want %d", len(ice.Failures()), len(exp.Failures))
	}
	return ice.Result
}

// assertPrimaryResults checks the manifest's primaryResultCount / primaryResults /
// excludedMetadataTables view of a management result.
func assertPrimaryResults(t *testing.T, result *QueryResult, sc parityScenario) {
	t.Helper()
	got := result.PrimaryResults()
	if sc.PrimaryResultCount != 0 && len(got) != sc.PrimaryResultCount {
		t.Fatalf("PrimaryResults length = %d, want %d (names: %v)",
			len(got), sc.PrimaryResultCount, TableNames(result))
	}
	for i, exp := range sc.PrimaryResults {
		if got[i].Name() != exp.TableName {
			t.Errorf("primary[%d] name = %q, want %q", i, got[i].Name(), exp.TableName)
		}
		if got[i].RowCount() != exp.RowCount {
			t.Errorf("primary[%d] RowCount = %d, want %d", i, got[i].RowCount(), exp.RowCount)
		}
		if names := got[i].ColumnNames(); len(exp.ColumnNames) > 0 {
			if strings.Join(names, ",") != strings.Join(exp.ColumnNames, ",") {
				t.Errorf("primary[%d] columns = %v, want %v", i, names, exp.ColumnNames)
			}
		}
	}
	for _, name := range sc.ExcludedMetadata {
		for _, p := range got {
			if p.Name() == name {
				t.Errorf("metadata table %q leaked into PrimaryResults", name)
			}
		}
		if _, err := result.GetTable(name); err != nil {
			t.Errorf("metadata table %q not reachable via GetTable: %v", name, err)
		}
	}
}

// QUERY-22: a clean ingest returns normally and parses to Succeeded, with
// both tablets and the whole-command totals reported once, read from the first tablet row.
// This scenario cannot show that the totals are not summed; QUERY-28 and the local totals
// test do that.
func TestConformance_QUERY22_IngestClean(t *testing.T) {
	sc, result, err := ingestScenario(t, "v1_mgmt_ingest_clean")
	if err != nil {
		t.Fatalf("a clean ingest must not raise: %v", err)
	}
	if sc.IngestCommand.Raises {
		t.Fatal("manifest expects the clean fixture not to raise")
	}
	// The manifest's primaryResultCount: a clean response is one table, and the guard must
	// not have consumed or hidden it.
	assertPrimaryResults(t, result, sc)
	parsed, perr := ParseIngestCommandResult(result)
	if perr != nil {
		t.Fatalf("ParseIngestCommandResult: %v", perr)
	}
	assertIngestCommandResult(t, parsed, sc.IngestCommand)
}

// QUERY-23: a total failure raises the typed error, which carries the typed
// failures and the parsed result, and names each failure's Details in its message.
func TestConformance_QUERY23_IngestTotalFailure(t *testing.T) {
	sc, _, err := ingestScenario(t, "v1_mgmt_ingest_total_failure")
	if !sc.IngestCommand.Raises {
		t.Fatal("manifest expects the total-failure fixture to raise")
	}
	parsed := assertRaisedIngestError(t, err, sc.IngestCommand)
	assertIngestCommandResult(t, parsed, sc.IngestCommand)
	assertPlaceholderRow(t, sc, parsed)
}

// QUERY-24: a total failure with two failed sources of mixed kind carries one
// typed entry per source, in fixture order, neither collapsed nor dropped.
func TestConformance_QUERY24_IngestTotalFailureMultiSource(t *testing.T) {
	sc, _, err := ingestScenario(t, "v1_mgmt_ingest_total_failure_multi_source")
	if !sc.IngestCommand.Raises {
		t.Fatal("manifest expects the multi-source fixture to raise")
	}
	parsed := assertRaisedIngestError(t, err, sc.IngestCommand)
	assertIngestCommandResult(t, parsed, sc.IngestCommand)
	assertPlaceholderRow(t, sc, parsed)
}

// QUERY-25: a partial failure returns normally; the TOC's PrettyName
// makes the secondary result set reachable as "Failures", both primaries are exposed, and the
// typed result shows the landed tablet next to the failed source.
func TestConformance_QUERY25_IngestPartialFailure(t *testing.T) {
	sc, result, err := mgmtScenario(t, "v1_mgmt_ingest_partial_failure")
	if err != nil {
		t.Fatalf("a partial failure must not raise: %v", err)
	}
	if sc.IngestCommand == nil {
		t.Fatal("manifest query.v1_mgmt_ingest_partial_failure.ingestCommand missing")
	}
	if sc.IngestCommand.Raises {
		t.Fatal("manifest expects the partial fixture not to raise")
	}
	// The named result set resolves through the existing accessor.
	if _, err := result.GetTable("Failures"); err != nil {
		t.Fatalf("GetTable(%q) after TOC enrichment: %v", "Failures", err)
	}
	assertPrimaryResults(t, result, sc)
	parsed, perr := ParseIngestCommandResult(result)
	if perr != nil {
		t.Fatalf("ParseIngestCommandResult: %v", perr)
	}
	assertIngestCommandResult(t, parsed, sc.IngestCommand)
}

// QUERY-26: the empty load raises like any total failure, and its single
// entry is recognizable as whole-command and transient without touching Details.
func TestConformance_QUERY26_IngestEmptyLoad(t *testing.T) {
	sc, _, err := ingestScenario(t, "v1_mgmt_ingest_empty_load")
	exp := sc.IngestCommand
	if !exp.Raises {
		t.Fatal("manifest expects the empty-load fixture to raise")
	}
	parsed := assertRaisedIngestError(t, err, exp)
	assertIngestCommandResult(t, parsed, exp)
	assertPlaceholderRow(t, sc, parsed)
	if len(parsed.Failures) != 1 {
		t.Fatalf("empty load should carry exactly one whole-command failure, got %d",
			len(parsed.Failures))
	}
	if f := parsed.Failures[0]; !f.WholeCommand() || f.Kind() != FailureKindTransient {
		t.Errorf("empty-load failure: WholeCommand=%v Kind=%q, want true/Transient",
			f.WholeCommand(), f.Kind())
	}
}

// QUERY-28: a partial failure with TWO committed tablets and two failed
// sources of mixed FailureKind. The only shared scenario where multi-row behavior is
// observable: a last-row read of the whole-command totals and an outcome inferred from a
// single-row primary each pass every other fixture and fail this one. It does NOT discriminate
// a first-row HasErrors read (the engine writes HasErrors uniformly, so both rows carry true)
// nor summed totals; the local tests in ingest_command_result_test.go pin those.
func TestConformance_QUERY28_IngestPartialFailureMultiTablet(t *testing.T) {
	sc, result, err := ingestScenario(t, "v1_mgmt_ingest_partial_failure_multi_tablet")
	if err != nil {
		t.Fatalf("a partial failure must not raise: %v", err)
	}
	if sc.IngestCommand.Raises {
		t.Fatal("manifest expects the multi-tablet partial fixture not to raise")
	}
	// The named result set resolves through the existing accessor.
	if _, err := result.GetTable(failuresTableName); err != nil {
		t.Fatalf("GetTable(%q) after TOC enrichment: %v", failuresTableName, err)
	}
	assertPrimaryResults(t, result, sc)
	parsed, perr := ParseIngestCommandResult(result)
	if perr != nil {
		t.Fatalf("ParseIngestCommandResult: %v", perr)
	}
	assertIngestCommandResult(t, parsed, sc.IngestCommand)
}

// QUERY-29: the derived robustness corpus. One subtest per entry of
// `manifest.ingestRobustness.scenarios`, each fixture a mutation of a recorded answer.
// The corrupted TOC variants must produce the
// base's typed outcome unchanged (names, TOC cells and classification decide nothing), and
// the variant with the failures set removed under HasErrors true must fail typed.
//
// primaryResults/primaryResultCount are deliberately not asserted here: names and
// classification are exactly what these fixtures corrupt. A new variant runs with no code
// change, which is the point of the manifest-driven loop.
func TestConformance_QUERY29_IngestRobustnessCorpus(t *testing.T) {
	dir := findConformanceDir(t)
	scenarios := loadParityManifest(t, dir).IngestRobustness.Scenarios
	if len(scenarios) == 0 {
		t.Fatal("manifest.ingestRobustness.scenarios is empty: the derived corpus " +
			"must be enumerated in the manifest, not per language")
	}
	for _, name := range scenarios {
		t.Run(name, func(t *testing.T) {
			sc, result, err := ingestScenario(t, name)
			exp := sc.IngestCommand
			switch {
			case exp.RaiseKind == "parse":
				var parse *IngestCommandParseError
				if !errors.As(err, &parse) {
					t.Fatalf("error = %v (%T), want *IngestCommandParseError", err, err)
				}
				// messageIncludes is optional: only the HasErrors gate's "HasErrors" has a
				// fixed substring; cannot-read refusals assert the error type alone. A
				// PRESENT but empty list is manifest drift (nil = absent, non-nil = present:
				// encoding/json keeps the distinction), the guard the other six loops carry.
				if exp.MessageIncludes != nil && len(exp.MessageIncludes) == 0 {
					t.Fatal("a present messageIncludes must not be empty")
				}
				for _, want := range exp.MessageIncludes {
					if !strings.Contains(parse.Message, want) {
						t.Errorf("refusal message %q must carry %q", parse.Message, want)
					}
				}
			case exp.Raises:
				assertIngestCommandResult(t, assertRaisedIngestError(t, err, exp), exp)
			default:
				if err != nil {
					t.Fatalf("corrupted presentation data must not change the outcome: %v", err)
				}
				parsed, perr := ParseIngestCommandResult(result)
				if perr != nil {
					t.Fatalf("ParseIngestCommandResult: %v", perr)
				}
				assertIngestCommandResult(t, parsed, exp)
			}
		})
	}
}

// QUERY-27: a prefixed "@QueryStatus" table whose rows are all Info/Verbose passes
// the in-band error guard and is classified as metadata, so it never surfaces as a primary result.
func TestConformance_QUERY27_NonErrorQueryStatusIsMetadata(t *testing.T) {
	sc, result, err := mgmtScenario(t, "v1_mgmt_info_status")
	if sc.MgmtStatus == nil {
		t.Fatal("manifest query.v1_mgmt_info_status.mgmtStatus missing")
	}
	if sc.MgmtStatus.Raises {
		t.Fatal("manifest expects a non-error @QueryStatus body not to raise")
	}
	if err != nil {
		t.Fatalf("a non-error @QueryStatus body must not raise: %v", err)
	}
	assertPrimaryResults(t, result, sc)
}

// QUERY-18: the in-band error channel is untouched. An in-band @QueryStatus
// Severity-Error row still raises the management error, with the message the manifest pins.
// TestConformance_QUERY18_MgmtInBandError covers the same fixture with the hard-coded
// substring; this one proves the manifest and the implementation agree.
func TestConformance_QUERY18_MgmtErrorFromManifest(t *testing.T) {
	sc, _, err := mgmtScenario(t, "v1_mgmt_error_status")
	if sc.MgmtError == nil {
		t.Fatal("manifest query.v1_mgmt_error_status.mgmtError missing")
	}
	if !sc.MgmtError.Raises {
		t.Fatal("manifest expects the in-band error fixture to raise")
	}
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("error = %v (%T), want *QueryError", err, err)
	}
	if !strings.Contains(qe.Message, sc.MgmtError.MessageIncludes) {
		t.Errorf("message %q must contain the manifest's %q", qe.Message, sc.MgmtError.MessageIncludes)
	}
	// The new detector must not have claimed this response.
	var ice *IngestCommandError
	if errors.As(err, &ice) {
		t.Error("an in-band error must not be reported as an ingest command error")
	}
}
