package queryclient

// Typed outcome of a `.ingest into table` management command.
//
// The engine reports the outcome of that command as data, not through the error channel:
// the primary INGEST_RESULT table carries one row per committed tablet (or a single
// nil-GUID placeholder row when nothing committed), and a secondary result set named
// `Failures` carries one row per failed source. A totally failed ingest therefore arrives
// as an HTTP 200 that looks like a success unless it is read properly, which is what
// ParseIngestCommandResult and the ExecuteMgmt guard below do.
//
// Five rules carry the design:
//
//   - The primary decides. "Did any row commit a tablet" is read off the primary's typed
//     columns alone. A failures result set populates the typed failures; it does not
//     authorize the raise. Keying the raise on the name `Failures` made the verdict depend on
//     a four-link chain (the engine emits a TOC, the SDK finds it, the ordinal maps, one cell
//     reads exactly `Failures`) and breaking any link restored the silent-success bug.
//   - Names decide nothing. Recognizing an ingest outcome, binding its two tables,
//     deriving the outcome and every refusal are functions of the per-table column-name
//     schemas, the cells of tables bound that way, and the wire order of the tables. On the v1
//     wire a result-set name is a TOC data cell copied over a positional name, so any rule
//     that reads one rests the verdict on presentation, which is the defect three review
//     rounds each found moved rather than removed. resolveIngestTables makes the rule
//     structural instead of disciplinary: it never sees a name, so a later edit cannot
//     reintroduce one. Names may appear in the messages built here, which decide nothing.
//   - Never guess. A half-matching shape fails typed (*IngestCommandParseError), never as an
//     empty success; a null in one of the four identity columns is malformed rather than a
//     fabricated zero, while a null in an informational column normalizes to empty so a
//     malformed free-text cell cannot turn a partial failure into an error.
//   - Read cells strictly, and only here. The parse reads every cell through the strict
//     readers at the bottom of this file, not through the exported Row accessors, whose
//     documented leniency (a structured value rendered as raw JSON text, a cell past the end of
//     a short row resolving as null) is public API and stays as it is. Only the absence of an
//     optional column, or a JSON null where one is allowed, means "not reported"; a short row,
//     a structured cell and an undecodable cell are shapes we cannot read and fail typed.
//   - Cross-check what the engine couples. HasErrors and the failure rows are written
//     from the same failed_sources list, so a tablet-bearing response that claims errors while
//     no failure row was bound is unproducible: it fails typed instead of reading as a success,
//     which keeps even a lost failures binding loud.
//   - Never read free text. Outcome and retryability come from the tablet rule, ErrorCode
//     and FailureKind only; Details is carried verbatim for humans.
//
// This lives with the query/management result model rather than in the ingest client
// because ExecuteMgmt has to raise it. The streaming-ingest types (/v1/rest/ingest) are
// unrelated and unchanged.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"go.edelbyte.io/sdk/api/failure"
)

// failuresTableName is the engine-wide logical name of the secondary failure result set
// (FAILURES_RESULT_SET_NAME). On the v1 wire the table arrives named positionally and gets
// this name from a TableOfContents data cell; on v2 the DataTable frame carries it as
// an unvalidated header string. Both are presentation, so the outcome path never reads it:
// the constant documents that logical name for tests and docs;
// GetTable("Failures") callers type the literal, and nothing in the outcome path reads it.
const failuresTableName = "Failures"

// nilTabletID is the placeholder the engine writes into TabletId/ContainerId on the
// total-failure row: an all-zero GUID, not a JSON null.
const nilTabletID = "00000000-0000-0000-0000-000000000000"

// wholeCommandSourcePath is the literal IngestionSourcePath of a failure that describes the
// whole command rather than one source.
const wholeCommandSourcePath = "All"

// INGEST_RESULT / INGEST_FAILURES_RESULT column names.
const (
	colTabletID         = "TabletId"
	colContainerID      = "ContainerId"
	colRowsIngested     = "RowsIngested"
	colHasErrors        = "HasErrors"
	colRecordsSkipped   = "RecordsSkipped"
	colRecordsRecovered = "RecordsRecovered"

	colIngestionSourcePath = "IngestionSourcePath"
	colErrorCode           = "ErrorCode"
	colDetails             = "Details"
	colFailureKind         = "FailureKind"
)

// ingestCoreColumns are the four identity columns of INGEST_RESULT, and having all four *is*
// the shape gate. INGEST_RESULT is the only engine schema carrying more than one
// of them, so the full set is a unique fingerprint; six others carry exactly one
// (SHOW_TABLET_DETAILS, MERGE_TABLETS_RESULT, DROP_DATA_RESULT and ATTACH_TABLET_RESULT carry
// TabletId, SHOW_CLUSTER_SCRATCH_CONTAINERS carries ContainerId, SET_COMMAND_RESULT carries
// RowsIngested), and every earlier attempt at a smaller "anchor" set made some of those
// commands claim the ingest shape and raise. RecordsSkipped/RecordsRecovered are optional
// throughout: they are whole-command totals, and their absence means "not reported".
var ingestCoreColumns = []string{colTabletID, colContainerID, colRowsIngested, colHasErrors}

// ingestFailureColumns are the four columns of INGEST_FAILURES_RESULT, and carrying all four
// is how the failures result set is recognized: the fingerprint identifies it without its name.
// One other engine schema knows this convention, EXECUTE_DATABASE_SCRIPT_RESULT, and it carries
// Details alone, which is why the broken-schema fingerprint below needs two of the four rather
// than one.
var ingestFailureColumns = []string{
	colIngestionSourcePath, colErrorCode, colDetails, colFailureKind,
}

// brokenFailuresColumnCount is how many of the four ingestFailureColumns a table must carry to
// count as a *broken* failures result set rather than an unrelated table.
const brokenFailuresColumnCount = 2

// IngestOutcome is the verdict on a `.ingest into table` command.
type IngestOutcome string

// Ingest outcomes.
const (
	// IngestOutcomeSucceeded means at least one tablet was committed and nothing failed.
	IngestOutcomeSucceeded IngestOutcome = "Succeeded"
	// IngestOutcomePartiallyFailed means at least one tablet was created and at least one
	// source failed. The command does not raise.
	IngestOutcomePartiallyFailed IngestOutcome = "PartiallyFailed"
	// IngestOutcomeFailed means nothing was committed: no row of the primary named a real
	// tablet. ExecuteMgmt raises *IngestCommandError for this outcome.
	IngestOutcomeFailed IngestOutcome = "Failed"
)

// FailureKind is the normalized retry classification of an ingest failure. Retry decisions
// key on this (and on ErrorCode), never on the free-text Details.
type FailureKind string

// Failure kinds.
const (
	// FailureKindPermanent will fail again on retry: quarantine the source.
	FailureKindPermanent FailureKind = "Permanent"
	// FailureKindTransient may succeed on retry.
	FailureKindTransient FailureKind = "Transient"
	// FailureKindUnknown is a FailureKind value this SDK does not recognize. It is never
	// mapped onto permanent or transient; the raw engine string stays available on the
	// IngestFailure.
	FailureKindUnknown FailureKind = "Unknown"
)

// IngestTablet is one committed tablet of a `.ingest into table` command.
type IngestTablet struct {
	// TabletID is the created tablet's GUID.
	TabletID string
	// ContainerID is the GUID of the container the tablet was written to.
	ContainerID string
	// RowsIngested is the number of rows this tablet holds.
	RowsIngested int64
}

// IngestFailure is one row of the `Failures` result set: a source that did not land, or
// (with IngestionSourcePath "All") a reason that applies to the whole command.
type IngestFailure struct {
	// IngestionSourcePath is the failed source's URI, or "All" for a whole-command reason.
	IngestionSourcePath string
	// ErrorCode is the engine's stable error kind, e.g. "BadRequest", "Unavailable", "Other".
	ErrorCode string
	// Details is the engine's free-text explanation including the cause chain. Report it,
	// log it, show it to a human; never branch on it.
	Details string
	// FailureKind is the engine's raw classification string, preserved verbatim.
	// Use Kind() for the normalized value.
	FailureKind string
}

// Kind returns the normalized failure kind. Matching ignores surrounding whitespace and case
// (a spelling difference, not a semantic guess); anything else reports FailureKindUnknown,
// never permanent or transient.
func (f IngestFailure) Kind() FailureKind {
	trimmed := strings.TrimSpace(f.FailureKind)
	switch {
	case strings.EqualFold(trimmed, string(FailureKindPermanent)):
		return FailureKindPermanent
	case strings.EqualFold(trimmed, string(FailureKindTransient)):
		return FailureKindTransient
	default:
		return FailureKindUnknown
	}
}

// WholeCommand reports whether this failure describes the whole command rather than one
// source (the engine writes IngestionSourcePath "All"). It is emitted when no individual
// source can be blamed, including the empty-load case where every source ingested zero rows.
func (f IngestFailure) WholeCommand() bool {
	return f.IngestionSourcePath == wholeCommandSourcePath
}

// IngestCommandResult is the typed outcome of a `.ingest into table` command. Obtain it with
// ParseIngestCommandResult, or from the Result field of an *IngestCommandError.
type IngestCommandResult struct {
	// Outcome is derived tablet-count first: no committed tablet means Failed,
	// otherwise no failures means Succeeded, otherwise PartiallyFailed.
	Outcome IngestOutcome
	// Tablets holds every committed tablet. It is empty on a total failure; the engine's
	// nil-GUID placeholder row is not a tablet.
	Tablets []IngestTablet
	// Failures holds every failure row, in engine order. Empty on a clean success, and also
	// when a failed ingest's `Failures` set never reached the client (see IngestCommandError).
	Failures []IngestFailure
	// HasErrors is the engine's flag, OR-accumulated over every row of the primary rather
	// than read from the first row, so a mixed primary never reads as clean. It is also
	// the redundancy that keeps a lost failures binding loud: see
	// assertHasErrorsAgreesWithFailures.
	HasErrors bool
	// RecordsSkipped is the whole-command total of skipped records, read from the first
	// tablet row only (the engine writes it once and nulls it elsewhere), nil when the
	// engine did not report it. Never summed across rows.
	RecordsSkipped *int64
	// RecordsRecovered is the whole-command total of recovered records, same placement rule.
	RecordsRecovered *int64
}

// IngestCommandParseError is returned when a management response half-matches the
// `.ingest into table` shape: the primary carries some but not all INGEST_RESULT columns, a
// `Failures` result set is missing one of its columns, or a cell the engine declares
// non-nullable is null or unreadable. The parser refuses instead of reporting an empty
// success: assuming success on an unrecognized shape is the bug class this feature
// exists to close.
//
// It is reachable through both error families a caller may already match: the
// client-side *ResultShapeError the strict accessors return, and the *QueryError family
// ExecuteMgmt has always raised, so existing error handling around a management call keeps
// holding now that the call reads cells. See Unwrap.
type IngestCommandParseError struct {
	// Message is the rendered shape problem, naming the table, row and column at fault.
	Message string
	// Cause is the underlying row-reader failure (ErrColumnNotFound, ErrTypeMismatch) when
	// the problem was reading a cell, nil when the schema itself was wrong.
	Cause error

	requestID string
}

func (e *IngestCommandParseError) Error() string { return "edelbyte: " + e.Message }

// An unreadable answer is the server's: a 200 whose shape cannot be read. It is permanent, and the
// engine sent no code. The request id is set when ExecuteMgmt raises it.
func (e *IngestCommandParseError) Permanent() bool         { return true }
func (e *IngestCommandParseError) Origin() Origin          { return failure.Service }
func (e *IngestCommandParseError) ErrorCode() string       { return "" }
func (e *IngestCommandParseError) HTTPStatus() int         { return http.StatusOK }
func (e *IngestCommandParseError) ClientRequestID() string { return e.requestID }

var _ Error = (*IngestCommandParseError)(nil)

// Unwrap exposes the parse failure through every family a caller may match with errors.As
// or errors.Is: *ResultShapeError (a client-side shape mismatch, as SingleResult/SingleRow/
// Scalar report one), *QueryError (the management-error family, with StatusCode 200 marking an
// in-band problem inside a committed HTTP 200), and the underlying cell error when there is
// one, so errors.Is(err, ErrTypeMismatch) still holds.
func (e *IngestCommandParseError) Unwrap() []error {
	unwrapped := []error{
		&ResultShapeError{Message: e.Message},
		&QueryError{StatusCode: http.StatusOK, Message: e.Message, RequestID: e.requestID, origin: failure.Service},
	}
	if e.Cause != nil {
		unwrapped = append(unwrapped, e.Cause)
	}
	return unwrapped
}

// ParseIngestCommandResult reads the typed outcome of a `.ingest into table` command from a
// management result.
//
// It returns (nil, nil) when the result is not an ingest outcome at all, so a caller can use
// it to test a management result of unknown provenance. It returns an
// *IngestCommandParseError when the result looks like an ingest outcome but cannot be read: a
// failures result set beside some but not all identity columns, a failures set whose own
// schema is broken, a null or unreadable cell in an identity column, a row shorter than its
// table's column list or a structured value in any cell it reads, or a tablet-bearing primary
// whose accumulated HasErrors is true while no failure row was bound. An unrecognized shape is
// never reported as an empty success, because reading a failed ingest as a success is the bug
// this whole feature exists to close.
//
// Which table is which is decided by resolveIngestTables from column schemas and wire order
// alone, never from a result-set name or a primary-result classification.
func ParseIngestCommandResult(result *QueryResult) (*IngestCommandResult, error) {
	if result == nil {
		return nil, nil
	}
	columnSets := make([]columnNameSet, len(result.Tables))
	for i := range result.Tables {
		columnSets[i] = newColumnNameSet(columnNamesOf(result.Tables[i].Columns))
	}
	resolved := resolveIngestTables(columnSets)

	if idx := resolved.brokenFailures; idx != absentTable {
		// A table carrying *some* of the failures columns beside a full ingest table is a
		// broken failures set, not an absent one. Refusing beats reporting a partial success
		// whose failure detail was silently dropped. The message may name the table: a
		// diagnostic decides nothing.
		broken := newTable(result.Tables[idx])
		return nil, &IngestCommandParseError{Message: fmt.Sprintf(
			"table %d (%q) carries part of the failures result set but is missing %s; "+
				"columns present: %s",
			idx,
			broken.Name(),
			strings.Join(missingColumns(broken, ingestFailureColumns), ", "),
			strings.Join(broken.ColumnNames(), ", "))}
	}

	if resolved.ingest == absentTable {
		if resolved.partialIngest != absentTable && resolved.failures != absentTable {
			// The one exception to the four-column gate: no table carries all four identity
			// columns, but one carries some of them and a failures set is present. That cannot be
			// one of the six colliding command schemas, because none of them produces that set, so
			// it is a malformed ingest and stays loud rather than reading as another command's
			// result.
			partial := newTable(result.Tables[resolved.partialIngest])
			return nil, &IngestCommandParseError{Message: fmt.Sprintf(
				"the response carries a failures result set, and table %d (%q) has %s but is "+
					"missing %s; refusing to guess the outcome of what looks like a malformed "+
					".ingest into table result",
				resolved.partialIngest,
				partial.Name(),
				strings.Join(presentColumns(partial, ingestCoreColumns), ", "),
				strings.Join(missingColumns(partial, ingestCoreColumns), ", "))}
		}
		return nil, nil // some other command's result set
	}

	out := &IngestCommandResult{}
	if resolved.failures != absentTable {
		parsed, err := parseIngestFailures(newTable(result.Tables[resolved.failures]))
		if err != nil {
			return nil, err
		}
		out.Failures = parsed
	}
	if err := out.readTablets(newTable(result.Tables[resolved.ingest])); err != nil {
		return nil, err
	}
	if err := out.assertHasErrorsAgreesWithFailures(); err != nil {
		return nil, err
	}
	out.Outcome = deriveIngestOutcome(len(out.Tablets), len(out.Failures))
	return out, nil
}

// --- table resolution ---

// columnNameSet is one result table's column names as a set. It is the whole input the ingest
// table resolution gets to see, per table, which makes "names decide nothing" structural: a
// result-set name, a TOC cell or a primary-result classification cannot reach the decision,
// because the function is never handed one.
type columnNameSet map[string]struct{}

// newColumnNameSet turns a table's column names into a set.
func newColumnNameSet(names []string) columnNameSet {
	set := make(columnNameSet, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}
	return set
}

// countOf returns how many of cols the set contains.
func (s columnNameSet) countOf(cols []string) int {
	found := 0
	for _, col := range cols {
		if _, ok := s[col]; ok {
			found++
		}
	}
	return found
}

// hasAll reports whether the set contains every one of cols.
func (s columnNameSet) hasAll(cols []string) bool { return s.countOf(cols) == len(cols) }

// hasAny reports whether the set contains at least one of cols.
func (s columnNameSet) hasAny(cols []string) bool { return s.countOf(cols) > 0 }

// absentTable is the ingestTableIndices value for "the response carries no such table".
const absentTable = -1

// ingestTableIndices is what resolveIngestTables returns: positions in the response's table
// list (wire order), plus the two typed refusal cases. Indices, not tables, because an index
// cannot be renamed by an enrichment step and carries no presentation with it; the caller maps
// them back to tables and builds any message.
type ingestTableIndices struct {
	// ingest is the ingest primary: the first table carrying all four identity columns, or
	// absentTable, which means the response is not an ingest outcome at all.
	ingest int
	// failures is the failures result set: the first table, excluding the ingest/partial one,
	// carrying all four failures columns, or absentTable.
	failures int
	// partialIngest is a table carrying *some* identity columns, resolved only when no table
	// carries all four.
	partialIngest int
	// brokenFailures is a table carrying at least brokenFailuresColumnCount of the failures
	// columns where a full failures set should have been. A typed refusal.
	brokenFailures int
}

// resolveIngestTables decides which table of a management response is the ingest primary and
// which is the failures result set, as indices, from the per-table column-name sets and their
// wire order alone.
//
// The parameter type is the enforcement. Every earlier version of this logic consulted a
// result-set name, a TOC cell or a primary-result classification, and each became a
// silent-success defect in turn: the raise was gated on the name `Failures`, the failures set
// was looked up by that name outright, and the primary was picked out of PrimaryResults() (so
// TOC-driven classification decided recognition) with the same name excluding it from the
// failures side. On the v1 wire all of that data comes out of TOC cells: one blanked or
// colliding PrettyName was enough to drop both tables and report a clean success for a failed
// ingest. None of it reaches this function. Refusal messages are built by the caller, where a
// display name is a diagnostic that decides nothing.
func resolveIngestTables(columnSets []columnNameSet) ingestTableIndices {
	resolved := ingestTableIndices{
		ingest:         absentTable,
		failures:       absentTable,
		partialIngest:  absentTable,
		brokenFailures: absentTable,
	}
	for i, set := range columnSets {
		if set.hasAll(ingestCoreColumns) {
			resolved.ingest = i
			break
		}
	}
	if resolved.ingest == absentTable {
		for i, set := range columnSets {
			if set.hasAny(ingestCoreColumns) {
				resolved.partialIngest = i
				break
			}
		}
	}
	excluded := func(i int) bool { return i == resolved.ingest || i == resolved.partialIngest }

	// Wire order decides between two failures-shaped tables: the engine emits exactly one, so
	// the tie is synthetic either way, and every alternative tie-break available here (the name,
	// the TOC ordinal) is a TOC read.
	for i, set := range columnSets {
		if !excluded(i) && set.hasAll(ingestFailureColumns) {
			resolved.failures = i
			break
		}
	}

	// The broken-schema fingerprint: two of the four columns rather than one, because
	// EXECUTE_DATABASE_SCRIPT_RESULT carries Details on its own and it is the one other command
	// that knows this convention. Only beside a *full* ingest table, because a partial one is
	// exactly the six colliding command schemas the four-column gate excludes.
	if resolved.failures == absentTable && resolved.ingest != absentTable {
		for i, set := range columnSets {
			if !excluded(i) && set.countOf(ingestFailureColumns) >= brokenFailuresColumnCount {
				resolved.brokenFailures = i
				break
			}
		}
	}

	// Deliberately resolved as nothing: a failures-shaped table with no identity column
	// anywhere. Refusing it would misread a future command that adopts the `Failures` convention
	// with a different primary schema as an ingest. So such a response parses to (nil, nil) and
	// its rows stay reachable by name.
	return resolved
}

// readTablets fills Tablets, HasErrors and the whole-command totals from the primary
// INGEST_RESULT table. Rows whose TabletId is the nil-GUID placeholder (or blank) are not
// tablets: they are how the engine reports that nothing was committed.
func (r *IngestCommandResult) readTablets(primary *Table) error {
	for i := 0; i < primary.RowCount(); i++ {
		if err := r.readTabletRow(primary, i); err != nil {
			return err
		}
	}
	return nil
}

// readTabletRow folds one INGEST_RESULT row into the result.
func (r *IngestCommandResult) readTabletRow(primary *Table, index int) error {
	row, err := strictRow(primary, index)
	if err != nil {
		return err
	}
	hasErrors, err := row.requireBool(colHasErrors)
	if err != nil {
		return err
	}
	// OR-accumulated over every row, the placeholder row included: the engine writes
	// HasErrors uniformly across the rows of one response, and a mixed one must not read
	// as clean.
	r.HasErrors = r.HasErrors || hasErrors

	tabletID, err := row.requireString(colTabletID)
	if err != nil {
		return err
	}
	if isPlaceholderTabletID(tabletID) {
		// The engine's "nothing was committed" placeholder, not a tablet. Its remaining
		// identity cells are not read at all, so the null rule below only ever fires on a
		// row that claims to be a real tablet.
		return nil
	}
	containerID, err := row.requireString(colContainerID)
	if err != nil {
		return err
	}
	rows, err := row.requireLong(colRowsIngested)
	if err != nil {
		return err
	}
	firstTablet := len(r.Tablets) == 0
	r.Tablets = append(r.Tablets, IngestTablet{
		TabletID:     tabletID,
		ContainerID:  containerID,
		RowsIngested: rows,
	})
	if !firstTablet {
		return nil
	}
	// The whole-command totals are written once, on the first tablet row, and nulled
	// everywhere else. Read them there and nowhere else: summing across rows would
	// multiply the true value, and re-reading a later row would null it out.
	if r.RecordsSkipped, err = row.nullableLong(colRecordsSkipped); err != nil {
		return err
	}
	r.RecordsRecovered, err = row.nullableLong(colRecordsRecovered)
	return err
}

// assertHasErrorsAgreesWithFailures is the HasErrors consistency gate: a tablet-bearing result
// whose accumulated HasErrors is true while no failure row was bound fails typed instead of
// reporting a success.
//
// The engine writes HasErrors as `!failed_sources.is_empty()` on every tablet row and builds
// the failure rows from that same list of failed sources, so on engine output a
// tablet-bearing response with HasErrors true always carries at least one failure row. The
// state this refuses is therefore unproducible: reaching it means the failures binding was lost
// or the response is not the contract, and reporting Succeeded there is exactly the silent
// success this feature removes. HasErrors lives in the primary's own cells, which no name or
// TOC cell feeds, so the check survives arbitrary corruption of every name and TOC cell in the
// response.
//
// The gate is deliberately one-directional: failure rows with HasErrors false still report
// PartiallyFailed, because that direction is loud rather than silent, and a zero-tablet result
// is not gated either because its raise path is already loud with or without detail.
func (r *IngestCommandResult) assertHasErrorsAgreesWithFailures() error {
	if len(r.Tablets) == 0 || !r.HasErrors || len(r.Failures) > 0 {
		return nil
	}
	return &IngestCommandParseError{Message: "the primary result reports HasErrors=true on " +
		"committed tablets, but no failures result set was found (or it carried no rows); the " +
		"engine always couples the two, so the failure detail was lost. " +
		"Refusing to report a success that hides errors"}
}

// parseIngestFailures reads the failures result set. Its schema needs no check here: the table
// was bound by carrying all four ingestFailureColumns, and a table carrying only some of them
// is refused earlier as a broken failures set.
func parseIngestFailures(failures *Table) ([]IngestFailure, error) {
	out := make([]IngestFailure, 0, failures.RowCount())
	for i := 0; i < failures.RowCount(); i++ {
		f, err := readIngestFailure(failures, i)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, nil
}

// readIngestFailure reads one row of the `Failures` result set.
//
// Every column here is informational: none is one of the four identity columns the shape gate
// depends on, and none decides the outcome. A null therefore normalizes to "" instead of
// failing typed, so a malformed free-text cell cannot turn a partial failure into an
// error. A null FailureKind normalizes to "", which Kind() reports as the explicit
// FailureKindUnknown rather than guessing.
//
// Normalizing covers nulls and nothing else. The row is bound strictly first, so a row
// shorter than the failures table's column list, or a structured value in one of these cells,
// is a shape we cannot read and fails typed. A truncated row read as three nulls and an empty
// Details still counted as a failure row, which satisfied the HasErrors gate while the detail
// it was supposed to carry was gone.
func readIngestFailure(failures *Table, index int) (IngestFailure, error) {
	var f IngestFailure
	row, err := strictRow(failures, index)
	if err != nil {
		return f, err
	}
	if f.IngestionSourcePath, err = row.informationalString(colIngestionSourcePath); err != nil {
		return f, err
	}
	if f.ErrorCode, err = row.informationalString(colErrorCode); err != nil {
		return f, err
	}
	if f.Details, err = row.informationalString(colDetails); err != nil {
		return f, err
	}
	f.FailureKind, err = row.informationalString(colFailureKind)
	return f, err
}

// deriveIngestOutcome maps tablet and failure counts onto the outcome, tablet-count first:
// an ingest that committed nothing is Failed whether or not a readable `Failures` set
// says why, and only then does the failure list separate a clean success from a partial one.
// Deriving failures-first instead reports Succeeded for a response that committed nothing,
// which is the silent success this feature exists to close. This order also makes the outcome
// agree with the ExecuteMgmt guard by construction.
func deriveIngestOutcome(tablets, failures int) IngestOutcome {
	switch {
	case tablets == 0:
		return IngestOutcomeFailed
	case failures == 0:
		return IngestOutcomeSucceeded
	default:
		return IngestOutcomePartiallyFailed
	}
}

// isPlaceholderTabletID reports whether a TabletId cell marks the total-failure placeholder
// row instead of a committed tablet. The engine writes the nil GUID, and the rule is wider:
// an empty or whitespace-only id counts too, because "no id" must never read as "a tablet
// landed" and an exact nil-GUID comparison lets a blank id through as a committed tablet.
//
// The comparison is exact on the canonical hyphenated spelling after the Unicode trim
// (strings.TrimSpace trims by unicode.IsSpace, so a NBSP-padded id is caught too) and
// case-insensitive: braced, 32-digit and parenthesized nil-GUID spellings are
// ordinary non-nil ids, like any other string the engine never writes. The case rule is symmetry:
// the nil GUID carries no letters. Parsing the cell as a GUID instead would read all three
// spellings as the placeholder, which is louder but breaks parity with the other SDKs.
//
// A null TabletId does not reach here: a null in one of the four identity columns is
// malformed, which is the more specific rule, so it fails typed in requireString first.
func isPlaceholderTabletID(tabletID string) bool {
	trimmed := strings.TrimSpace(tabletID)
	return trimmed == "" || strings.EqualFold(trimmed, nilTabletID)
}

// --- cell readers (strict) ---
//
// The total-failure guard reads cells inside ExecuteMgmt, which it never did before, so every
// reader failure is converted to *IngestCommandParseError rather than propagated raw:
// everything this file returns stays inside the management-error family, so a caller's
// existing error handling around a management call still holds.
//
// The reads are strict, and strict here means only the *absence* of an optional column (or a
// JSON null where one is allowed) reads as "not reported"/normalized. A row shorter than its
// table's column list, a structured value (JSON object or array) in a cell the parse reads, and
// any cell the decode cannot make sense of are "a shape we cannot read" and fail typed.
// The same goes for scalars of the wrong type: the six string columns take JSON strings only,
// the three count columns integral JSON numbers only, HasErrors JSON booleans only. A row
// *longer* than the column list is the one shape that is tolerated: its extra cells are
// unreachable by name and are ignored.
//
// They are also local to this file, which is the point of the decision rather than an accident
// of it. The exported Row accessors are deliberately lenient: GetString hands a structured
// value back as its raw JSON text, and a cell past the end of a short row resolves as null.
// That is documented public API for a general-purpose reader, so the strict rule binds the
// ingest parse path only and the strictness lives here. Both leniencies were live
// silent-success paths in this parser: a structured TabletId cell turned a total failure into a
// committed tablet, and a truncated failures row satisfied the HasErrors gate with its detail
// gone.

// ingestRow is one row of an ingest result table, bound for strict reading. It holds the raw
// cells rather than a Row so the reads cannot pick up the exported accessors' leniency by
// accident.
type ingestRow struct {
	table *Table
	index int
	cells []json.RawMessage
}

// strictRow binds row index of table, refusing a row shorter than the table's column list
// before a single cell is read (eagerly: a lazy per-cell check only covers the columns the
// parse happens to read and misses a row truncated behind them).
//
// Checking the width once, up front, is what keeps "the engine did not report this column"
// (absent from the schema, allowed) apart from "this row stops before a column the schema
// promises" (unreadable). Resolving the missing cell as a null conflates the two, and on a
// failures row that conflation was load-bearing: the row still parsed, so it still counted for
// the HasErrors cross-check, while the failure detail it was supposed to carry had vanished.
//
// The comparison is "at least as wide", not "exactly as wide": a row longer than the column list
// is tolerated, because its extra cells are unreachable by name and refusing them would
// make the parse stricter than the engine's own contract for no gain.
func strictRow(table *Table, index int) (ingestRow, error) {
	cells := table.raw.Rows[index]
	if len(cells) < len(table.schema.columns) {
		return ingestRow{}, &IngestCommandParseError{Message: fmt.Sprintf(
			"table %q row %d carries %d cell(s) but the table declares %d column(s) (%s); "+
				"refusing to read a row shorter than its column list",
			table.Name(), index, len(cells), len(table.schema.columns),
			strings.Join(table.ColumnNames(), ", "))}
	}
	return ingestRow{table: table, index: index, cells: cells}, nil
}

// cell resolves col to its raw JSON bytes. found is false only when the column is absent from
// the table's schema, which is the one "not reported" this parse accepts; indexing is
// safe because strictRow already established that the row is at least as wide as the schema.
func (r ingestRow) cell(col string) (json.RawMessage, bool) {
	idx, ok := r.table.schema.index[col]
	if !ok {
		return nil, false
	}
	return r.cells[idx], true
}

// requiredCell resolves a column the parse must be able to read. An absent column is refused
// like an unreadable one: the four identity columns and the four failures columns are how their
// tables were bound in the first place, so this cannot fire on a bound table.
func (r ingestRow) requiredCell(col string) (json.RawMessage, error) {
	raw, found := r.cell(col)
	if !found {
		return nil, r.cellReadError(col, fmt.Errorf("%w: %q (available: %s)",
			ErrColumnNotFound, col, strings.Join(r.table.ColumnNames(), ", ")))
	}
	return raw, nil
}

// requireString reads one of the four identity columns. A null cell is malformed: the engine
// declares these columns non-nullable, so coercing a null to "" would invent data the
// response does not carry.
func (r ingestRow) requireString(col string) (string, error) {
	raw, err := r.requiredCell(col)
	if err != nil {
		return "", err
	}
	if isJSONNull(raw) {
		return "", r.unexpectedNullError(col)
	}
	return r.decodeString(col, raw)
}

// requireLong reads an identity column as a count, with the same null rule as requireString.
func (r ingestRow) requireLong(col string) (int64, error) {
	raw, err := r.requiredCell(col)
	if err != nil {
		return 0, err
	}
	if isJSONNull(raw) {
		return 0, r.unexpectedNullError(col)
	}
	return r.decodeLong(col, raw)
}

// requireBool reads an identity column as a flag, with the same null rule as requireString.
func (r ingestRow) requireBool(col string) (bool, error) {
	raw, err := r.requiredCell(col)
	if err != nil {
		return false, err
	}
	if isJSONNull(raw) {
		return false, r.unexpectedNullError(col)
	}
	return r.decodeBool(col, raw)
}

// informationalString reads a column that carries information but decides nothing: a null
// normalizes to "" rather than failing the whole parse. Normalizing a null and reading
// strictly are orthogonal: a null is a value the engine can send, with a defined meaning, while
// a structured cell is a shape no reading of this column can recover.
func (r ingestRow) informationalString(col string) (string, error) {
	raw, err := r.requiredCell(col)
	if err != nil {
		return "", err
	}
	if isJSONNull(raw) {
		return "", nil
	}
	return r.decodeString(col, raw)
}

// nullableLong reads an optional whole-command total: nil when the column is absent from the
// schema or the cell is JSON null, the value otherwise (0 is a value, not "absent"). A cell
// that is present but does not decode is refused rather than reported as "not reported":
// "the engine did not send this" and "the engine sent something we cannot read" are different
// facts, and only the first one is safe to report as a missing total.
func (r ingestRow) nullableLong(col string) (*int64, error) {
	raw, found := r.cell(col)
	if !found {
		return nil, nil // the answer has no such column, not a broken response
	}
	if isJSONNull(raw) {
		return nil, nil
	}
	value, err := r.decodeLong(col, raw)
	if err != nil {
		return nil, err
	}
	return &value, nil
}

// decodeString reads a cell of one of the six string columns. JSON strings only: a number
// or a bool is the wrong type for the column the engine declares, and rendering it as its wire
// text is how a numeric TabletId (the JSON number 0) used to read as the perfectly plausible
// tablet id "0" - the scalar sibling of the structured-cell hole, and in the same
// silent-success direction, since neither "0" nor an object's raw JSON is the nil GUID or blank.
//
// A structured value keeps its own refusal so the message locates the problem: "this cell is an
// object" says more than "this cell is not a string".
func (r ingestRow) decodeString(col string, raw json.RawMessage) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	if isStructuredJSON(raw) {
		return "", r.structuredCellError(col)
	}
	return "", r.cellReadError(col, fmt.Errorf("%w: column %q value %s is not a JSON string",
		ErrTypeMismatch, col, raw))
}

// decodeLong reads a cell of one of the three count columns as an int64, refusing a structured
// value by that name rather than as a bare type mismatch: the message is a diagnostic, and "this
// cell is an object" locates the problem where "cannot be converted to int64" does not.
//
// Integral JSON numbers only, which is what unmarshalling into an int64 already means: a
// quoted number, a float (3.5 and 3.0 alike, so nothing is truncated) and a bool all fail here.
func (r ingestRow) decodeLong(col string, raw json.RawMessage) (int64, error) {
	var value int64
	if err := json.Unmarshal(raw, &value); err != nil {
		if isStructuredJSON(raw) {
			return 0, r.structuredCellError(col)
		}
		return 0, r.cellReadError(col, fmt.Errorf(
			"%w: column %q value %s cannot be converted to int64: %v", ErrTypeMismatch, col, raw, err))
	}
	return value, nil
}

// decodeBool reads HasErrors as a flag, with the same structured-value rule as decodeLong. JSON
// booleans only, again by construction: the string spellings "true"/"TRUE" and a numeric
// 0/1 are the wrong type for a bool column and fail to unmarshal.
func (r ingestRow) decodeBool(col string, raw json.RawMessage) (bool, error) {
	var value bool
	if err := json.Unmarshal(raw, &value); err != nil {
		if isStructuredJSON(raw) {
			return false, r.structuredCellError(col)
		}
		return false, r.cellReadError(col, fmt.Errorf(
			"%w: column %q value %s cannot be converted to bool: %v", ErrTypeMismatch, col, raw, err))
	}
	return value, nil
}

// isStructuredJSON reports whether a cell's raw bytes are a JSON object or array. Cells arrive
// as raw JSON, so the first non-space byte is the whole test.
func isStructuredJSON(raw json.RawMessage) bool {
	trimmed := strings.TrimLeft(string(raw), " \t\r\n")
	return strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[")
}

// unexpectedNullError reports a null in a column the engine declares non-nullable.
func (r ingestRow) unexpectedNullError(col string) *IngestCommandParseError {
	return &IngestCommandParseError{Message: fmt.Sprintf(
		"table %q row %d: column %q is null, but the engine declares it non-nullable",
		r.table.Name(), r.index, col)}
}

// structuredCellError refuses a structured value where the engine declares a scalar. The cell's
// own bytes stay out of the message: a structured Details cell can be arbitrarily large, and
// the column and row locate the problem well enough. Cause is ErrTypeMismatch so this refusal
// stays matchable next to every other unreadable cell.
func (r ingestRow) structuredCellError(col string) *IngestCommandParseError {
	return &IngestCommandParseError{
		Message: fmt.Sprintf("table %q row %d: column %q carries a structured value (a JSON "+
			"object or array) where the engine declares a scalar; refusing to read it as data",
			r.table.Name(), r.index, col),
		Cause: ErrTypeMismatch,
	}
}

// cellReadError wraps a cell-decode failure, keeping the underlying sentinel matchable.
func (r ingestRow) cellReadError(col string, cause error) *IngestCommandParseError {
	return &IngestCommandParseError{
		Message: fmt.Sprintf("table %q row %d: column %q cannot be read: %v",
			r.table.Name(), r.index, col, cause),
		Cause: cause,
	}
}

// --- schema helpers ---

// missingColumns returns the given columns the table does not carry, in the given order.
func missingColumns(t *Table, cols []string) []string {
	names := t.ColumnNames()
	var missing []string
	for _, col := range cols {
		if indexOfStr(names, col) < 0 {
			missing = append(missing, col)
		}
	}
	return missing
}

// presentColumns returns the given columns the table does carry, in the given order. Used to
// say in a parse error which half of the shape matched.
func presentColumns(t *Table, cols []string) []string {
	names := t.ColumnNames()
	var present []string
	for _, col := range cols {
		if indexOfStr(names, col) >= 0 {
			present = append(present, col)
		}
	}
	return present
}

// IngestCommandError is returned by ExecuteMgmt when a `.ingest into table` command
// committed nothing: the primary result parses as an ingest outcome and
// not one of its rows names a real tablet.
//
// The verdict is the primary's tablet rows alone, so the error also fires when the
// `Failures` set never reached the client: Result then carries an empty failure list and the
// message says so. An ingest that committed nothing is not a success even when nothing tells
// us why.
//
// Before the engine moved this outcome into the result table, the same failure arrived as an
// in-band @QueryStatus error and ExecuteMgmt returned a *QueryError. This error keeps that
// contract holding: match it with errors.As for the typed detail, or keep matching
// *QueryError (see Unwrap). A partial failure does not produce this error; read it
// from the result with ParseIngestCommandResult instead.
type IngestCommandError struct {
	// Message is the rendered failure: a summary line plus one line per failure row.
	Message string
	// Result is the parsed outcome, including every typed failure and the empty tablet list.
	Result *IngestCommandResult

	requestID string
}

func (e *IngestCommandError) Error() string { return e.Message }

// Permanent is the engine's verdict: true only when every failure's kind is Permanent, so an unknown
// kind is not permanent. With no failure rows the engine gave no verdict and the SDK's rule applies.
func (e *IngestCommandError) Permanent() bool {
	if len(e.Failures()) == 0 {
		return failure.Permanent(nil, failure.Service, http.StatusOK, nil)
	}
	for _, f := range e.Failures() {
		if f.Kind() != FailureKindPermanent {
			return false
		}
	}
	return true
}

// Origin is failure.Service: the engine answered 200 and reported the failure in it.
func (e *IngestCommandError) Origin() Origin { return failure.Service }

// ErrorCode is the ErrorCode every failure row shares, or "" when they differ or there are none.
func (e *IngestCommandError) ErrorCode() string {
	code := ""
	for i, f := range e.Failures() {
		if i > 0 && f.ErrorCode != code {
			return ""
		}
		code = f.ErrorCode
	}
	return code
}

// HTTPStatus is 200: the failure arrived inside a committed answer.
func (e *IngestCommandError) HTTPStatus() int { return http.StatusOK }

// ClientRequestID is the request id of the management call, set when ExecuteMgmt raises it.
func (e *IngestCommandError) ClientRequestID() string { return e.requestID }

var _ Error = (*IngestCommandError)(nil)

// Unwrap exposes the same failure as the management-error family's *QueryError, so a caller
// that handles a failed management command as *QueryError also matches a failed ingest with
// errors.As. StatusCode 200 marks an in-band failure inside a
// committed HTTP 200, exactly as assertNoV1ManagementError reports one.
func (e *IngestCommandError) Unwrap() error {
	return &QueryError{StatusCode: http.StatusOK, Message: e.Message, RequestID: e.requestID, origin: failure.Service}
}

// Failures returns the typed failure rows, or nil when there is no parsed result. Convenience
// for the common `errors.As` + "why did it fail" path.
func (e *IngestCommandError) Failures() []IngestFailure {
	if e.Result == nil {
		return nil
	}
	return e.Result.Failures
}

// assertNoIngestCommandFailure returns an *IngestCommandError when a management result is a
// `.ingest into table` that committed nothing.
//
// The condition is exactly two facts read off the primary result: it parses as an
// INGEST_RESULT (all four identity columns present), and no row of it carries a real
// tablet id. The name `Failures` is not part of it — keying the raise on that name made the
// guard depend on the engine emitting a TOC, the SDK finding it, the ordinal mapping and one
// cell reading exactly `Failures`, and an added TOC column was enough to break the chain and
// restore the silent success. No engine-real response changes verdict under this rule: clean
// and partial responses always carry at least one real tablet, total and empty-load responses
// never do.
//
// A response whose primary is not an ingest outcome returns normally, with any `Failures`
// rows still reachable by name; a partial failure returns normally too.
func assertNoIngestCommandFailure(result *QueryResult) error {
	parsed, err := ParseIngestCommandResult(result)
	if err != nil {
		// The primary is ingest-shaped but unreadable. There is no honest success to report
		// here, so surface the shape problem instead of a result.
		return err
	}
	// Keyed on the tablet rule itself rather than on Outcome == Failed: the guard is what the
	// outcome derivation has to agree with, not the other way round.
	if parsed == nil || len(parsed.Tablets) > 0 {
		return nil
	}
	return &IngestCommandError{Message: parsed.failureMessage(), Result: parsed}
}

// failureMessage renders the total-failure message: one summary line, then one line per failure
// carrying the source path, the engine's error code, the raw failure kind and the Details
// text. Details is reported here, never parsed. With no failure rows to name the message says
// that instead of promising detail it does not have.
func (r *IngestCommandResult) failureMessage() string {
	if len(r.Failures) == 0 {
		return "edelbyte: ingest command failed: no tablets were created, and the response " +
			"carried no failure detail (no Failures result set reached the client)"
	}
	lines := make([]string, 0, len(r.Failures)+1)
	lines = append(lines, fmt.Sprintf(
		"edelbyte: ingest command failed: no tablets were created (%d failure(s))",
		len(r.Failures)))
	for _, f := range r.Failures {
		lines = append(lines, fmt.Sprintf("  %s: %s (%s): %s",
			f.IngestionSourcePath, f.ErrorCode, f.FailureKind, f.Details))
	}
	return strings.Join(lines, "\n")
}

// withRequestID gives an ingest command error the request id of the call that raised it.
func withRequestID(err error, id string) error {
	switch e := err.(type) {
	case *IngestCommandError:
		e.requestID = id
	case *IngestCommandParseError:
		e.requestID = id
	}
	return err
}
