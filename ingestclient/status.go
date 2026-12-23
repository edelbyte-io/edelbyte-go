package ingestclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/lifecycle"
	"go.edelbyte.io/sdk/internal/retrier"
	"go.edelbyte.io/sdk/internal/wire"
)

// IngestionState is the state of an ingest request as its status row records it. Its value is the engine's text, the same
// string as Java's value and C#'s ToEngineText, to log, label with, compare or store; IngestionStateOther and
// IngestionStateNotFound are the SDK's own words.
type IngestionState string

const (
	// IngestionStateSucceeded: the data was committed. Recorded only for the requests and levels that record a success (see IngestTracking).
	IngestionStateSucceeded IngestionState = "Succeeded"
	// IngestionStateFailed: the request failed; see IngestionStatusRow.FailureDetails.
	IngestionStateFailed IngestionState = "Failed"
	// IngestionStateOther: a state this SDK does not know; IngestionStatusRow.OtherStatus holds the text.
	IngestionStateOther IngestionState = "Other"
	// IngestionStateInProgress: a queued request that has no outcome yet. It is not terminal: a wait goes on.
	IngestionStateInProgress IngestionState = "InProgress"
	// IngestionStateNotFound: only on an IngestionStatusEntry, for an id asked for that has no row. It is not a verdict
	// that the request is lost: a row may not be visible yet, may never be written under the request's tracking level, or
	// may be hidden from the caller. Never send the data again because of it: that ingests it twice.
	IngestionStateNotFound IngestionState = "NotFound"
)

// IngestionSourceKind says how a request was ingested. Its value is the engine's text, the same string as Java's value and
// C#'s ToEngineText, to log, label with, compare or store; IngestionSourceKindOther is the SDK's own word. The zero value,
// IngestionSourceKindNotReported, means the engine said nothing.
type IngestionSourceKind string

const (
	// IngestionSourceKindNotReported: no SourceKind column, an empty value, or a NotFound entry.
	IngestionSourceKindNotReported IngestionSourceKind = ""
	// IngestionSourceKindOther: a kind this SDK does not know; OtherSourceKind holds the text.
	IngestionSourceKindOther IngestionSourceKind = "Other"
	// IngestionSourceKindInline: sent and read in the request.
	IngestionSourceKindInline IngestionSourceKind = "DirectIngest"
	// IngestionSourceKindQueuedForSize: queued because the payload was large.
	IngestionSourceKindQueuedForSize IngestionSourceKind = "DirectIngestQueuedForSize"
	// IngestionSourceKindQueuedForThrottling: queued because the engine was throttling.
	IngestionSourceKindQueuedForThrottling IngestionSourceKind = "DirectIngestQueuedForThrottling"
	// IngestionSourceKindQueued: queued, the reason is not known.
	IngestionSourceKindQueued IngestionSourceKind = "DirectIngestQueued"
)

// IngestionFailureKind says why a failed ingest request failed. Its value is the engine's text, the same string as Java's
// value and C#'s ToEngineText; IngestionFailureKindOther is the SDK's own word.
type IngestionFailureKind string

const (
	// IngestionFailureKindPermanent: sending the same data again fails the same way.
	IngestionFailureKindPermanent IngestionFailureKind = "Permanent"
	// IngestionFailureKindTransient: the failure may pass; sending the data again may succeed.
	IngestionFailureKindTransient IngestionFailureKind = "Transient"
	// IngestionFailureKindExhausted: a stored (queued) request that ran out of attempts.
	IngestionFailureKindExhausted IngestionFailureKind = "Exhausted"
	// IngestionFailureKindOther: a kind this SDK does not know; IngestionFailureDetails.OtherFailureKind holds the text.
	IngestionFailureKindOther IngestionFailureKind = "Other"
)

// IngestionFailureDetails are the failure details of a failed ingest request.
type IngestionFailureDetails struct {
	// ErrorCode is the engine's error code, for example BadRequest_ParseError.
	ErrorCode string
	// ErrorDetails is the engine's error text.
	ErrorDetails string
	FailureKind  IngestionFailureKind
	// OtherFailureKind is the engine's text when FailureKind is IngestionFailureKindOther, else empty.
	OtherFailureKind string
}

// IngestionStatusRow is one row of .show ingestion status: one attempt of one ingest request. It is read by column
// name; columns this SDK does not know are ignored, and a field is its zero value when its column is absent or null.
type IngestionStatusRow struct {
	// ID is the ingest id the request was sent with: its source id.
	ID uuid.UUID
	// RequestID is the client request id the request was sent with; for this SDK's ingest,
	// IngestionResult.RequestID.
	RequestID string
	Status    IngestionState
	// OtherStatus is the engine's text when Status is IngestionStateOther, else empty.
	OtherStatus string
	// StartedOn is when the attempt started (UTC).
	StartedOn time.Time
	// Tag is the tag the request was sent with; empty when none, and when the column is absent.
	Tag      string
	Database string
	// Table is the bare table name; Namespace is its path, empty at the root (and when the column is absent).
	Table     string
	Namespace string
	// SourceKind says how the request was ingested; IngestionSourceKindNotReported when the engine does not say.
	SourceKind IngestionSourceKind
	// OtherSourceKind is the engine's text when SourceKind is IngestionSourceKindOther, else empty.
	OtherSourceKind string
	// Duration is how long the attempt took; StartedOn plus Duration is when it ended.
	Duration time.Duration
	// ServiceCorrelationID is the engine's correlation id for the attempt; uuid.Nil on an in-progress row.
	ServiceCorrelationID uuid.UUID
	// FailureDetails are the failure details of a failed attempt, else nil.
	FailureDetails *IngestionFailureDetails
	// PrincipalJSON is the principal that sent the request, as raw JSON.
	PrincipalJSON string
	// IngestionPropertiesJSON are the ingestion properties the engine recorded, as raw JSON.
	IngestionPropertiesJSON string
}

// terminal reports whether the row is a final answer: only Succeeded and Failed end a wait.
func (r IngestionStatusRow) terminal() bool {
	return r.Status == IngestionStateSucceeded || r.Status == IngestionStateFailed
}

// IngestionStatus is the status rows of one ingest request, looked up by its source id.
//
// No rows does not mean lost. A success is recorded only under the levels that record it (see IngestTracking; a failure
// always), and a queued ingest has an in-progress row while it waits (a lookup that names its table shows it) but none
// when it settles untracked. A row may also be not visible yet, or hidden from the caller. Do not send the data again
// because a request has no row: that ingests it twice.
type IngestionStatus struct {
	// ID is the source id looked up.
	ID uuid.UUID
	// Rows are newest first: an engine retry or a resend under the same source id adds one; a duplicate delivery
	// appears once.
	Rows []IngestionStatusRow
}

// Latest is the newest row, or nil when there is none.
func (s IngestionStatus) Latest() *IngestionStatusRow {
	if len(s.Rows) == 0 {
		return nil
	}
	return &s.Rows[0]
}

// HasRows reports whether the request has at least one row.
func (s IngestionStatus) HasRows() bool { return len(s.Rows) > 0 }

// IngestionStatusEntry is the status of one ingest request as QueryIngestionStatus answers it: what a caller needs of the
// request's newest row.
type IngestionStatusEntry struct {
	// ID is the ingest id (source id) of the request.
	ID uuid.UUID
	// Tag is the tag the request was sent with; empty when none, and for IngestionStateNotFound.
	Tag    string
	Status IngestionState
	// OtherStatus is the engine's text when Status is IngestionStateOther, else empty.
	OtherStatus string
	SourceKind  IngestionSourceKind
	// OtherSourceKind is the engine's text when SourceKind is IngestionSourceKindOther, else empty.
	OtherSourceKind string
	// ErrorCode and ErrorDetails are the engine's error code and text, only when Status is IngestionStateFailed.
	ErrorCode    string
	ErrorDetails string
}

const (
	// namespaceSeparator splits a qualified table name: "a::b::t" is the namespace "a::b" and the table "t".
	namespaceSeparator = "::"

	// The refusals of a query; each follows rejectedPrefix.
	badTableSegmentText = "table must not have an empty namespace or name segment"
	nilIDText           = "ids must not contain the empty id"
	noIDsOrTagText      = "give ids, a tag, or both"
)

// split is the namespace and the bare name of the table, split at the last "::"; the namespace of a root table is empty.
func (s scope) split() (namespace, table string) {
	if i := strings.LastIndex(s.table, namespaceSeparator); i >= 0 {
		return s.table[:i], s.table[i+len(namespaceSeparator):]
	}
	return "", s.table
}

// stage is the scope stage of every lookup: always pinned to a namespace, "" for the root.
func (s scope) stage() string {
	namespace, table := s.split()
	return "Database=='" + literalEscaper.Replace(s.database) + "' and Namespace=='" + literalEscaper.Replace(namespace) +
		"' and Table=='" + literalEscaper.Replace(table) + "'"
}

// literalEscaper escapes the content of a single-quoted KQL string literal, so a quote or backslash in a name cannot
// end the literal and rewrite the predicate. A name without one is sent unchanged.
var literalEscaper = strings.NewReplacer(`\`, `\\`, `'`, `\'`, "\n", `\n`, "\r", `\r`, "\t", `\t`)

// QueryIngestionStatus reads the status of ingest requests with the read-only .show ingestion status, one entry per id.
// The filter gives ids (the source ids of the requests), a tag, or both, and may give a start time, sent as given; see
// IngestionStatusFilter for what is refused before anything is sent. A filter from StatusFilterOf narrows by the
// result's id, tag and start; its request id is not a filter.
//
// With ids, the answer has one entry per distinct id, in the order given; an id that has no row reads
// IngestionStateNotFound (see there: it is not a verdict that the request is lost). With only a tag, it has one entry per
// id found, newest first, and never IngestionStateNotFound. An id with several rows (an engine retry, a resend, a
// duplicate delivery) is its newest row; of two at the same time, a terminal one. One command per 100 ids, each sent
// again as a read (WithRetryPolicy), no wait. lookupTimeout bounds the lookup, retries included; zero is 30 s, negative an error.
//
// A table that also receives queued ingests from another flow cannot be queried for in-progress rows: the engine fails
// the command with 501, which is returned as is.
//
// A tag is sent as a KQL literal and the service decides: a tag longer than the ingest call allows is an ordinary lookup.
// A tag that is not valid UTF-8 is the one refusal: a client *IngestError with no status and no RequestID, before any
// token or request.
//
// A failure is an *IngestError with the lookup's RequestID and no SourceID; StatusCode is the HTTP status of the
// answer that carried it (200 for an in-band error, an undecodable body or an unreadable row), or 0 for a
// transport failure or the deadline. A token provider failure, a cancellation and a closed client come back as for
// IngestStream.
func (c *DirectIngestClient) QueryIngestionStatus(ctx context.Context, filter IngestionStatusFilter,
	lookupTimeout time.Duration) ([]IngestionStatusEntry, error) {
	target, asked, ie := checkFilter(filter)
	if ie != nil {
		return nil, ie
	}

	var rows []IngestionStatusRow
	err := c.oneShot(ctx, lookupTimeout, func(ctx context.Context, onRequest func(requestID, database string)) error {
		var err error
		rows, err = c.queryRows(ctx, target, asked, terms(filter.Tag, filter.StartedOn), onRequest)
		return err
	})
	if err != nil {
		return nil, err
	}
	return collapse(rows, asked), nil
}

// checkFilter checks a filter's values before any token or request, and returns its scope and distinct ids.
func checkFilter(f IngestionStatusFilter) (scope, []uuid.UUID, *IngestError) {
	target := scope{f.Database, f.Table}
	if ie := target.check(); ie != nil {
		return target, nil, ie
	}
	if slices.Contains(strings.Split(f.Table, namespaceSeparator), "") {
		return target, nil, rejected(badTableSegmentText)
	}
	if slices.Contains(f.IDs, uuid.Nil) {
		return target, nil, rejected(nilIDText)
	}
	if bad := checkTag(f.Tag, ""); bad != nil {
		return target, nil, bad
	}
	asked := distinct(f.IDs)
	if len(asked) == 0 && f.Tag == "" {
		return target, nil, rejected(noIDsOrTagText)
	}
	return target, asked, nil
}

// distinct is ids without repeats, in the order given.
func distinct(ids []uuid.UUID) []uuid.UUID {
	seen := map[uuid.UUID]bool{}
	var out []uuid.UUID
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// queryRows sends the query: one command with no ids, else one per lookupChunk ids, each ending in terms.
func (c *DirectIngestClient) queryRows(ctx context.Context, target scope, ids []uuid.UUID, terms []string,
	onRequest func(requestID, database string)) ([]IngestionStatusRow, error) {
	if len(ids) == 0 {
		return c.sendLookup(ctx, target, predicate(nil, terms), onRequest)
	}
	var rows []IngestionStatusRow
	for chunk := range slices.Chunk(ids, lookupChunk) {
		got, err := c.sendLookup(ctx, target, predicate(chunk, terms), onRequest)
		if err != nil {
			return nil, err
		}
		rows = append(rows, got...)
	}
	return rows, nil
}

// terms are the predicate terms after the ids: Tag == "t" and StartedOn >= datetime(…), each only when given.
func terms(tag string, startedOn time.Time) []string {
	var out []string
	if tag != "" {
		out = append(out, "Tag == "+quoteTag(tag))
	}
	if !startedOn.IsZero() {
		out = append(out, "StartedOn >= "+wire.KQLDateTime(startedOn))
	}
	return out
}

// queuedTerm leaves out the requests the engine ingested inline, which leave no row of their own to wait for: what is
// not inline is queued, kinds a later engine adds included. Only a wait on a tag alone carries it.
const queuedTerm = `SourceKind != "` + string(IngestionSourceKindInline) + `"`

// predicate is the predicate stage: Id == guid(x) for one id, Id in (guid(x), …) for more, then terms, joined by and.
func predicate(ids []uuid.UUID, terms []string) string {
	var parts []string
	switch len(ids) {
	case 0:
	case 1:
		parts = append(parts, "Id == guid("+ids[0].String()+")")
	default:
		list := make([]string, len(ids))
		for i, id := range ids {
			list[i] = "guid(" + id.String() + ")"
		}
		parts = append(parts, "Id in ("+strings.Join(list, ", ")+")")
	}
	return strings.Join(append(parts, terms...), " and ")
}

// tagEscaper escapes a tag as a double-quoted KQL string literal needs.
var tagEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`, "\r", `\r`, "\t", `\t`)

// quoteTag is tag as a double-quoted KQL string literal.
func quoteTag(tag string) string { return `"` + tagEscaper.Replace(tag) + `"` }

// collapse is one entry per asked id, in the order asked, from the newest row of each and IngestionStateNotFound for
// an id with none; with no ids asked (a tag query), one entry per id found, newest first. A request sent without an id
// has the empty id in every row, so those rows are told apart by request id, one entry per request, as in the wait.
func collapse(rows []IngestionStatusRow, asked []uuid.UUID) []IngestionStatusEntry {
	ordered := orderedRows(rows)
	entries := []IngestionStatusEntry{}
	if len(asked) == 0 {
		seen := map[requestKey]bool{}
		for _, r := range ordered {
			if k := keyOf(r); !seen[k] {
				seen[k] = true
				entries = append(entries, entryOf(r))
			}
		}
		return entries
	}
	newest := map[uuid.UUID]IngestionStatusRow{}
	for _, r := range slices.Backward(ordered) {
		newest[r.ID] = r
	}
	for _, id := range asked {
		r, found := newest[id]
		if !found {
			entries = append(entries, IngestionStatusEntry{ID: id, Status: IngestionStateNotFound})
			continue
		}
		entries = append(entries, entryOf(r))
	}
	return entries
}

// requestKey tells the requests of a tag apart: by source id, and by request id for a request sent without an id.
type requestKey struct {
	id        uuid.UUID
	requestID string
}

func keyOf(r IngestionStatusRow) requestKey {
	if r.ID == uuid.Nil {
		return requestKey{r.ID, r.RequestID}
	}
	return requestKey{id: r.ID}
}

// entryOf is the entry of a row; the error fields only for a failed one.
func entryOf(r IngestionStatusRow) IngestionStatusEntry {
	e := IngestionStatusEntry{ID: r.ID, Tag: r.Tag, Status: r.Status, OtherStatus: r.OtherStatus, SourceKind: r.SourceKind,
		OtherSourceKind: r.OtherSourceKind}
	if r.Status == IngestionStateFailed && r.FailureDetails != nil {
		e.ErrorCode, e.ErrorDetails = r.FailureDetails.ErrorCode, r.FailureDetails.ErrorDetails
	}
	return e
}

const (
	// defaultLookupTimeout bounds one lookup, or one poll of a wait.
	defaultLookupTimeout = 30 * time.Second
	// lookupChunk is the most ids one command asks for.
	lookupChunk           = 100
	lookupRequestIDPrefix = "EBGO.mgmt"
	lookupCommandPrefix   = ".show ingestion status | where "
	lookupCommandSuffix   = " | order by StartedOn desc"
	// countCommandSuffix gives one row: the queued attempts of a tag (an attempt is an id, request id and start), those
	// with no terminal row, and the earliest start. An attempt shown both in progress and settled counts as settled.
	countCommandSuffix = " | summarize Settled = countif(Status in ('Succeeded', 'Failed')) by Id, RequestId, StartedOn" +
		" | summarize Total = count(), Active = countif(Settled == 0), StartedOn = min(StartedOn)"
	lookupFailedPrefix = "Ingest status lookup failed: "
)

// oneShot runs a lookup on an open client under lookupTimeout (zero is 30 s).
func (c *DirectIngestClient) oneShot(ctx context.Context, lookupTimeout time.Duration,
	run func(ctx context.Context, onRequest func(requestID, database string)) error) error {
	if lookupTimeout < 0 {
		return fmt.Errorf("edelbyte: ingest: lookupTimeout must not be negative, got %s", lookupTimeout)
	}
	if lookupTimeout == 0 {
		lookupTimeout = defaultLookupTimeout
	}
	rctx, release, err := c.life.Begin(ctx)
	if err != nil {
		return closedRefusal()
	}
	defer release()

	dctx, cancel := context.WithTimeout(rctx, lookupTimeout)
	defer cancel()
	var requestID, database string
	err = run(dctx, func(id, db string) { requestID, database = id, db })
	// A failure of the lookup itself is kept, whether Close or the deadline came after; the caller's own cancellation
	// still wins.
	if err != nil && dctx.Err() != nil && (ctx.Err() != nil || !isLookupFailure(err)) {
		return c.lookupCut(ctx, rctx, requestID, database, lookupTimeout, err)
	}
	return err
}

// isLookupFailure reports whether err is a failure of the lookup itself, already logged. An attempt that a done context
// cut is never an *IngestError, so this one came first.
func isLookupFailure(err error) bool {
	var ie *IngestError
	return errors.As(err, &ie) && !ie.local && !errors.Is(err, ErrClosed)
}

// lookupCut types a lookup stopped by a done context: the caller's context error, ErrClosed, or its own deadline.
func (c *DirectIngestClient) lookupCut(ctx, rctx context.Context, requestID, database string, limit time.Duration,
	err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("edelbyte: ingest status lookup: %w", ctxError(ctx))
	}
	if lifecycle.Closed(rctx) {
		return closedError(requestID)
	}
	return c.lookupFailed(ctx, database, fmt.Sprintf("deadline exceeded (lookup deadline %d ms)", limit.Milliseconds()), 0,
		requestID, err)
}

// lookupFailed is lookupError, logged.
func (c *DirectIngestClient) lookupFailed(ctx context.Context, database, detail string, status int, requestID string,
	cause error) *IngestError {
	ie := lookupError(detail, status, requestID, cause)
	c.logLookup(ctx, database, ie)
	return ie
}

// logLookup writes the one error line of a failed lookup, naming the database of its command.
func (c *DirectIngestClient) logLookup(ctx context.Context, database string, ie *IngestError) {
	attrs := []any{"database", database, "requestId", ie.RequestID}
	if failure.ShowStatus(ie.StatusCode) {
		attrs = append(attrs, "status", ie.StatusCode)
	}
	c.logger().ErrorContext(ctx, "edelbyte: ingest status lookup failed", append(attrs, "error", ie.logLine)...)
}

// lookupError is a failed lookup as an *IngestError with the lookup's request id.
func lookupError(detail string, status int, requestID string, cause error) *IngestError {
	return &IngestError{StatusCode: status, Message: lookupFailedPrefix + detail, logLine: logText(detail), Cause: cause,
		RequestID: requestID}
}

// statusValue is one value of a wait: its source id and, for a result or a request found without an id, its request id.
// A settled value needs no poll: its request was answered completed at any tracking level, so it is done from the start
// and never pending, and its status has no rows.
type statusValue struct {
	id        uuid.UUID
	requestID string
	settled   bool
	// newest: only the newest row can end the wait, as for a request a tag alone found.
	newest bool
	rows   []IngestionStatusRow
}

// match is the row that ends a wait: for a result the newest terminal row of its own request, for an id the newest
// terminal row. A row in any other state stays in the rows but does not end a wait. A request found by a tag is decided
// by its newest attempt alone, whatever the older ones ended as.
func (v *statusValue) match() *IngestionStatusRow {
	if v.newest {
		if len(v.rows) > 0 && v.rows[0].terminal() {
			return &v.rows[0]
		}
		return nil
	}
	for i := range v.rows {
		if v.rows[i].terminal() && (v.requestID == "" || v.rows[i].RequestID == v.requestID) {
			return &v.rows[i]
		}
	}
	return nil
}

// resultValues is the values of results: each ends on its own request, and a completed one is settled at every level.
func resultValues(results []IngestionResult) []*statusValue {
	values := make([]*statusValue, len(results))
	for i, r := range results {
		values[i] = &statusValue{id: r.SourceID, requestID: r.RequestID,
			settled: r.SubmissionStatus == IngestSubmissionStatusCompleted}
	}
	return values
}

// done reports whether the value needs no more polls: settled, or with a row that ends a wait.
func (v *statusValue) done() bool { return v.settled || v.match() != nil }

func statuses(values []*statusValue) []IngestionStatus {
	out := make([]IngestionStatus, len(values))
	for i, v := range values {
		out[i] = IngestionStatus{ID: v.id, Rows: v.rows}
	}
	return out
}

// pollScope looks up values of one scope by id, lookupChunk ids per command, each ending in terms, and gives each its
// rows, newest first, as each command answers: a later command cut by the wait keeps what an earlier one found.
func (c *DirectIngestClient) pollScope(ctx context.Context, target scope, values []*statusValue, terms []string,
	onRequest func(requestID, database string)) error {
	// The ids in first-seen order, and the values of each.
	var ids []uuid.UUID
	byID := map[uuid.UUID][]*statusValue{}
	for _, v := range values {
		if _, seen := byID[v.id]; !seen {
			ids = append(ids, v.id)
		}
		byID[v.id] = append(byID[v.id], v)
	}
	for chunk := range slices.Chunk(ids, lookupChunk) {
		rows, err := c.sendLookup(ctx, target, predicate(chunk, terms), onRequest)
		if err != nil {
			return err
		}
		rowsByID := map[uuid.UUID][]IngestionStatusRow{}
		for _, r := range rows {
			rowsByID[r.ID] = append(rowsByID[r.ID], r)
		}
		for _, id := range chunk {
			for _, v := range byID[id] {
				v.rows = orderedRows(rowsByID[id])
			}
		}
	}
	return nil
}

// readTag reads the rows of a tag alone with one command, and replaces the group's values by one per request found,
// newest first. A request sent without an id is a value of its own, told apart by its request id. The values are
// replaced only once the read answered, so a read cut by the timeout keeps what the one before found.
func (c *DirectIngestClient) readTag(ctx context.Context, g *waitGroup, onRequest func(requestID, database string)) error {
	rows, err := c.sendLookup(ctx, g.target, predicate(nil, g.commandTerms()), onRequest)
	if err != nil {
		return err
	}
	var order []requestKey
	groups := map[requestKey][]IngestionStatusRow{}
	for _, r := range orderedRows(rows) {
		k := keyOf(r)
		if _, seen := groups[k]; !seen {
			order = append(order, k)
		}
		groups[k] = append(groups[k], r)
	}
	values := make([]*statusValue, len(order))
	for i, k := range order {
		values[i] = &statusValue{id: k.id, requestID: k.requestID, newest: true, rows: groups[k]}
	}
	g.values = values
	return nil
}

// orderedRows is rows newest first, an attempt delivered twice kept once. Of rows at the same time a terminal one comes
// first, so that when the engine briefly reports an attempt both in progress and settled the settled row is kept, by the
// query and the wait alike.
func orderedRows(rows []IngestionStatusRow) []IngestionStatusRow {
	type attempt struct {
		id        uuid.UUID
		requestID string
		startedOn time.Time
	}
	sorted := slices.Clone(rows)
	slices.SortStableFunc(sorted, func(a, b IngestionStatusRow) int {
		if c := b.StartedOn.Compare(a.StartedOn); c != 0 {
			return c
		}
		if a.terminal() != b.terminal() {
			if a.terminal() {
				return -1
			}
			return 1
		}
		return 0
	})
	seen := map[attempt]bool{}
	out := make([]IngestionStatusRow, 0, len(sorted))
	for _, r := range sorted {
		k := attempt{r.ID, r.RequestID, r.StartedOn}
		if !seen[k] {
			seen[k] = true
			out = append(out, r)
		}
	}
	return out
}

// fetchedToken carries the token sendLookup fetched to the management client's security source.
type fetchedToken struct{}

type contextTokenSource struct{}

func (contextTokenSource) BearerAuth(ctx context.Context) (wire.BearerAuth, error) {
	tok, _ := ctx.Value(fetchedToken{}).(auth.AccessToken)
	return wire.BearerAuth{Token: tok.Token, Scheme: tok.Scheme}, nil
}

// sendLookup sends one row command, the predicate after the scope stage, newest first.
func (c *DirectIngestClient) sendLookup(ctx context.Context, target scope, predicate string,
	onRequest func(requestID, database string)) ([]IngestionStatusRow, error) {
	t, requestID, err := c.exchange(ctx, target, " | where "+predicate+lookupCommandSuffix, onRequest)
	if err != nil || t == nil {
		return nil, err
	}
	rows, err := readStatusRows(t)
	if err != nil {
		return nil, c.lookupFailed(ctx, target.database, err.Error(), http.StatusOK, requestID, err)
	}
	c.logRows(ctx, rows, requestID)
	return rows, nil
}

// statusCount is the answer of a count command: the queued attempts of a tag, those with no terminal row, and the
// earliest start (zero when there is none).
type statusCount struct {
	total, active int64
	startedOn     time.Time
}

// sendCount sends the count command of a tag alone, whose terms are the tag, the queued term and the start bound.
func (c *DirectIngestClient) sendCount(ctx context.Context, target scope, terms []string,
	onRequest func(requestID, database string)) (statusCount, error) {
	t, requestID, err := c.exchange(ctx, target, " | where "+strings.Join(terms, " and ")+countCommandSuffix, onRequest)
	if err != nil {
		return statusCount{}, err
	}
	count, err := readCount(t)
	if err != nil {
		return statusCount{}, c.lookupFailed(ctx, target.database, err.Error(), http.StatusOK, requestID, err)
	}
	return count, nil
}

// readCount is the one row of a count command's answer; any other answer is an error.
func readCount(t *wire.ResultTable) (statusCount, error) {
	if t == nil || len(t.Rows) != 1 {
		return statusCount{}, errors.New("a count answers one row")
	}
	cell := func(name string) (string, error) {
		i := columnIndex(t.Columns, name)
		if i < 0 {
			return "", fmt.Errorf("the count has no %s column", name)
		}
		return cellAt(t.Rows[0], i), nil
	}
	var count statusCount
	for _, f := range []struct {
		name string
		into *int64
	}{{"Total", &count.total}, {"Active", &count.active}} {
		text, err := cell(f.name)
		if err != nil {
			return statusCount{}, err
		}
		if *f.into, err = strconv.ParseInt(strings.TrimSpace(text), 10, 64); err != nil {
			return statusCount{}, fmt.Errorf("column '%s': not a number: %s", f.name, text)
		}
	}
	raw, err := cell("StartedOn")
	if err != nil {
		return statusCount{}, err
	}
	if text, ok := cellString(raw); ok {
		count.startedOn, err = column("StartedOn", parseDatetime, text)
	}
	return count, err
}

// exchange sends one read-only .show ingestion status command, scoped to target, which is also its request database,
// with stages after the scope stage, and returns its result table (nil when the answer has none) and request id. A
// token provider failure is not wrapped, and an error after ctx is done is returned as is for the caller to type. The
// command is sent again as a read; only its last failure is logged as an error.
func (c *DirectIngestClient) exchange(ctx context.Context, target scope, stages string,
	onRequest func(requestID, database string)) (*wire.ResultTable, string, error) {
	requestID := lookupRequestIDPrefix + ";" + uuid.NewString()
	onRequest(requestID, target.database)
	table, err := retrier.Do(ctx, c.retrier, retrier.ReadOnly, requestID, c.logger(), func(int) (*wire.ResultTable, error) {
		return c.sendCommand(ctx, target, stages, requestID)
	})
	var ie *IngestError
	if errors.As(err, &ie) {
		c.logLookup(ctx, target.database, ie)
	}
	return table, requestID, err
}

// sendCommand is one attempt of exchange.
func (c *DirectIngestClient) sendCommand(ctx context.Context, target scope, stages, requestID string) (*wire.ResultTable, error) {
	tok, err := c.provider.GetToken(ctx, auth.TokenRequest{})
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		return nil, &tokenError{err: err}
	}
	c.logger().DebugContext(ctx, "edelbyte: looking up the ingestion status", "database", target.database,
		"requestId", requestID)
	answer, err := c.mgmt.Management(context.WithValue(ctx, fetchedToken{}, tok), &wire.ManagementRequest{
		Db:  target.database,
		Csl: lookupCommandPrefix + target.stage() + stages,
		Properties: &wire.RequestProperties{
			Options: wire.RequestOptions{"request_read_only": true},
		},
	}, wire.Headers{
		ClientRequestID: requestID,
	})
	var he *wire.HTTPError
	if errors.As(err, &he) {
		// A 401 drops the cached token.
		if he.StatusCode == http.StatusUnauthorized {
			c.dropToken()
		}
		ie := lookupError(he.Error(), he.StatusCode, requestID, nil)
		ie.retryAfter = he.RetryAfter
		return nil, ie
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		status := 0
		var te *wire.TransportError
		if errors.As(err, &te) {
			// A cut error body keeps its status; so does a 2xx body that cannot be decoded.
			status = max(te.StatusCode, te.AnswerStatus)
		}
		return nil, lookupError(err.Error(), status, requestID, err)
	}
	tables := answer.Tables
	if msg := inBandError(tables); msg != "" {
		return nil, lookupError(msg, http.StatusOK, requestID, nil)
	}
	for i := range tables {
		if !notResultTable[tables[i].TableName] {
			return &tables[i], nil
		}
	}
	return nil, nil
}

// logRows writes the debug lines of an answer: how many rows it had, each row whose status or source kind this SDK does
// not know, with the engine's text, and each failed row whose failure details could not be read. The tag is never logged.
func (c *DirectIngestClient) logRows(ctx context.Context, rows []IngestionStatusRow, requestID string) {
	log := c.logger()
	log.DebugContext(ctx, "edelbyte: ingestion status answered", "rows", len(rows), "requestId", requestID)
	for _, r := range rows {
		if r.Status == IngestionStateOther {
			log.DebugContext(ctx, "edelbyte: ingestion status row with an unknown status", "sourceId", r.ID, "status", r.OtherStatus)
		}
		if r.Status == IngestionStateFailed && r.FailureDetails == nil {
			log.DebugContext(ctx, "edelbyte: ingestion status row failed without readable failure details", "sourceId", r.ID)
		}
		if r.SourceKind == IngestionSourceKindOther {
			log.DebugContext(ctx, "edelbyte: ingestion status row with an unknown source kind", "sourceId", r.ID,
				"sourceKind", r.OtherSourceKind)
		}
	}
}

var (
	statusTables   = map[string]bool{"@QueryStatus": true, "QueryStatus": true}
	notResultTable = map[string]bool{"@QueryStatus": true, "QueryStatus": true, "TableOfContents": true,
		"@ExtendedProperties": true}
)

// inBandError is the error a @QueryStatus table reports in a 200 answer, or empty: a row of severity Error or worse.
func inBandError(tables []wire.ResultTable) string {
	var messages []string
	for _, t := range tables {
		if !statusTables[t.TableName] {
			continue
		}
		severity, description := columnIndex(t.Columns, "Severity"), columnIndex(t.Columns, "StatusDescription")
		if severity < 0 {
			continue
		}
		for _, row := range t.Rows {
			level, err := strconv.ParseFloat(strings.Trim(strings.TrimSpace(cellAt(row, severity)), `"`), 64)
			if err != nil || level > 1 {
				continue
			}
			text, _ := cellString(cellAt(row, description))
			if text == "" {
				text = "the management command reported an error"
			}
			messages = append(messages, text)
		}
	}
	return strings.Join(messages, "; ")
}

func columnIndex(columns []wire.ResultColumn, name string) int {
	return slices.IndexFunc(columns, func(c wire.ResultColumn) bool { return c.ColumnName == name })
}

// cellAt is the raw JSON of cell i, or empty when the row has none.
func cellAt[R ~[]byte](row []R, i int) string {
	if i < 0 || i >= len(row) {
		return ""
	}
	return string(row[i])
}

// cellString is a string cell's text; ok is false for an absent or null cell. Any other JSON value is an error.
func cellString(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" {
		return "", false
	}
	var s string
	if json.Unmarshal([]byte(raw), &s) != nil {
		return "", false
	}
	return s, true
}

// readStatusRows reads every row of t by column name; a row it cannot read is an error naming the row.
func readStatusRows(t *wire.ResultTable) ([]IngestionStatusRow, error) {
	names := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		names[i] = c.ColumnName
	}
	for _, name := range []string{"Id", "RequestId", "Status", "StartedOn"} {
		if !slices.Contains(names, name) {
			return nil, fmt.Errorf("the ingestion status has no %s column", name)
		}
	}
	rows := make([]IngestionStatusRow, 0, len(t.Rows))
	for i, cells := range t.Rows {
		r, err := readStatusRow(names, cells)
		if err != nil {
			return nil, fmt.Errorf("status row %d: %w", i+1, err)
		}
		rows = append(rows, r)
	}
	return rows, nil
}

// statusRowWire is a row as the engine sends it, found by column name (encoding/json matches names without case); the
// public row is built from it. A null cell and an absent column both leave the zero value.
//
// The three tags name the engine's columns: before Go 1.27 a type error names the Go field, not the key.
type statusRowWire struct {
	ID                   string  `json:"Id"`
	RequestID            *string `json:"RequestId"` // nil: null, which a required column does not take
	Status               *string // nil: null
	StartedOn            string
	ServiceCorrelationID string `json:"ServiceCorrelationId"`

	Tag, Database, Table, Namespace, SourceKind, Duration string
	FailureDetails, Principal, IngestionProperties        json.RawMessage
}

// readStatusRow decodes one row: the cells under their column names are one JSON object, read into a statusRowWire.
func readStatusRow(names []string, cells []json.RawMessage) (IngestionStatusRow, error) {
	object := make(map[string]json.RawMessage, len(names))
	for i, name := range names {
		if _, repeated := object[name]; !repeated && i < len(cells) {
			object[name] = cells[i]
		}
	}
	raw, err := json.Marshal(object)
	if err != nil {
		return IngestionStatusRow{}, err
	}
	var w statusRowWire
	var wrongType *json.UnmarshalTypeError
	if err := json.Unmarshal(raw, &w); errors.As(err, &wrongType) {
		return IngestionStatusRow{}, fmt.Errorf("column '%s': holds a JSON %s, not a string", wrongType.Field, wrongType.Value)
	} else if err != nil {
		return IngestionStatusRow{}, err
	}
	return w.toRow()
}

func (w statusRowWire) toRow() (IngestionStatusRow, error) {
	r := IngestionStatusRow{Tag: w.Tag, Database: w.Database, Table: w.Table, Namespace: w.Namespace}
	r.SourceKind, r.OtherSourceKind = sourceKindOf(w.SourceKind)
	if w.RequestID == nil {
		return r, errors.New("column 'RequestId': is null")
	}
	if w.Status == nil {
		return r, errors.New("column 'Status': is null")
	}
	r.RequestID = *w.RequestID
	r.Status, r.OtherStatus = statusOf(*w.Status)
	var err error
	if r.ID, err = column("Id", parseGUID, w.ID); err != nil {
		return r, err
	}
	if r.StartedOn, err = column("StartedOn", parseDatetime, w.StartedOn); err != nil {
		return r, err
	}
	if w.Duration != "" {
		if r.Duration, err = column("Duration", parseTimespan, w.Duration); err != nil {
			return r, err
		}
	}
	if w.ServiceCorrelationID != "" {
		if r.ServiceCorrelationID, err = column("ServiceCorrelationId", parseGUID, w.ServiceCorrelationID); err != nil {
			return r, err
		}
	}
	failure, err := column("FailureDetails", dynamic, string(w.FailureDetails))
	if err != nil {
		return r, err
	}
	r.FailureDetails = failureDetails(failure)
	if r.PrincipalJSON, err = column("Principal", dynamic, string(w.Principal)); err != nil {
		return r, err
	}
	r.IngestionPropertiesJSON, err = column("IngestionProperties", dynamic, string(w.IngestionProperties))
	return r, err
}

// column is parse of s, naming the column in its failure.
func column[T any](name string, parse func(string) (T, error), s string) (T, error) {
	v, err := parse(s)
	if err != nil {
		return v, fmt.Errorf("column '%s': %w", name, err)
	}
	return v, nil
}

// statusOf is the state of the engine's text, and the text when this SDK does not know it. NotFound is for entries,
// never read.
func statusOf(text string) (IngestionState, string) {
	switch s := IngestionState(text); s {
	case IngestionStateSucceeded, IngestionStateFailed, IngestionStateInProgress:
		return s, ""
	}
	return IngestionStateOther, text
}

// sourceKindOf is the kind of the engine's text, and the text when this SDK does not know it; no text is not reported.
func sourceKindOf(text string) (IngestionSourceKind, string) {
	switch k := IngestionSourceKind(text); k {
	case IngestionSourceKindNotReported, IngestionSourceKindInline, IngestionSourceKindQueuedForSize,
		IngestionSourceKindQueuedForThrottling, IngestionSourceKindQueued:
		return k, ""
	}
	return IngestionSourceKindOther, text
}

var guidText = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

func parseGUID(s string) (uuid.UUID, error) {
	if !guidText.MatchString(s) {
		return uuid.Nil, fmt.Errorf("not a guid: %s", s)
	}
	return uuid.Parse(s)
}

// parseDatetime reads a KQL datetime; one without a zone is UTC.
func parseDatetime(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), nil
	}
	t, err := time.Parse("2006-01-02T15:04:05.999999999", s)
	if err != nil {
		return time.Time{}, fmt.Errorf("not a datetime: %s", s)
	}
	return t, nil
}

// timespan is a KQL timespan: an optional sign and days, then hh:mm:ss and an optional fraction of up to 9 digits.
var timespan = regexp.MustCompile(`^(-?)(?:(\d+)\.)?(\d{1,2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?$`)

func parseTimespan(s string) (time.Duration, error) {
	m := timespan.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("not a timespan: %s", s)
	}
	n := func(v string) time.Duration {
		i, _ := strconv.ParseInt(v, 10, 64)
		return time.Duration(i)
	}
	d := n(m[2])*24*time.Hour + n(m[3])*time.Hour + n(m[4])*time.Minute + n(m[5])*time.Second
	if m[6] != "" {
		d += n((m[6] + "000000000")[:9])
	}
	if m[1] == "-" {
		d = -d
	}
	return d, nil
}

// dynamic is a dynamic cell as raw JSON, given as JSON or a JSON-encoded string; empty for none.
func dynamic(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" {
		return "", nil
	}
	if raw[0] != '"' {
		return raw, nil
	}
	s, _ := cellString(raw)
	if s == "" {
		return "", nil
	}
	if !json.Valid([]byte(s)) {
		return "", errors.New("a dynamic column holds no JSON")
	}
	return s, nil
}

func failureDetails(raw string) *IngestionFailureDetails {
	var o map[string]any
	if raw == "" || json.Unmarshal([]byte(raw), &o) != nil {
		return nil
	}
	field := func(name string) string { s, _ := o[name].(string); return s }
	d := &IngestionFailureDetails{ErrorCode: field("error_code"), ErrorDetails: field("error_details")}
	switch k := IngestionFailureKind(field("failure_kind")); k {
	case IngestionFailureKindPermanent, IngestionFailureKindTransient, IngestionFailureKindExhausted:
		d.FailureKind = k
	default:
		d.FailureKind, d.OtherFailureKind = IngestionFailureKindOther, string(k)
	}
	return d
}
