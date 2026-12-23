package ingestclient

import (
	"time"

	"github.com/google/uuid"
)

const (
	// startMargin is how much earlier than a start time the wait sends it, so clock skew or a slightly late value does
	// not hide a request's own rows. A start time built from results already carries it.
	startMargin = 5 * time.Minute
	// clientClockMargin is how far back the caller's clock is taken when an ingest answer has no readable Date.
	clientClockMargin = time.Minute
)

// IngestionStatusFilter is what a status query or wait looks for: a database, a table (which may be qualified:
// "sales::api::events"), and ids, a tag, or both. A zero field means none. Build one as a literal, or from ingest
// results with StatusFilterOf and StatusFiltersOf. It is checked when a call uses it, before any token or request: a
// blank database or table, a table name with an empty segment, the empty id, and neither ids nor tag are each an
// *IngestError. The tag is sent as given, and the SDK checks no length or character: the lookup sends it as a KQL
// literal and the service decides, so a long tag is an ordinary lookup (the engine's length limit applies to the ingest
// call only). The one refusal is text that is not valid UTF-8, which cannot be sent unchanged and is never replaced: "Ingest rejected: tag must be text that is valid Unicode", client origin, no status, the tag
// not shown.
type IngestionStatusFilter struct {
	Database string
	Table    string
	// IDs are source ids; nil or empty is none.
	IDs []uuid.UUID
	// Tag is the tag the requests were sent with; empty is none.
	Tag string
	// StartedOn keeps the rows that started at or after it; zero is none. The query sends it as given, the wait five
	// minutes earlier. A start time later than that, relative to the first request, hides its rows: leave it out when
	// unsure, and a wait on a tag alone finds the tag's earliest start itself.
	StartedOn time.Time

	// results are the ingest results the filter was built from: the wait ends each on its own request, refuses one
	// sent with TrackingFailuresOnly and does not poll a completed one.
	results []IngestionResult
}

// StatusFilterOf is the filter of one ingest result; see StatusFiltersOf.
func StatusFilterOf(result IngestionResult) IngestionStatusFilter {
	return StatusFiltersOf([]IngestionResult{result})[0]
}

// StatusFiltersOf is one filter per database and table of results, in first-seen order: their source ids, their tag
// when all share one, and a start five minutes before the earliest EnqueueStartedAt when every result has one. That
// start is already widened: neither the query nor the wait moves it again. The wait follows the results, not a later
// change to IDs.
func StatusFiltersOf(results []IngestionResult) []IngestionStatusFilter {
	var order []scope
	groups := map[scope][]IngestionResult{}
	for _, r := range results {
		k := scope{r.Database, r.Table}
		if _, seen := groups[k]; !seen {
			order = append(order, k)
		}
		groups[k] = append(groups[k], r)
	}
	filters := make([]IngestionStatusFilter, len(order))
	for i, k := range order {
		filters[i] = filterOfTable(groups[k])
	}
	return filters
}

func filterOfTable(results []IngestionResult) IngestionStatusFilter {
	first := results[0]
	f := IngestionStatusFilter{Database: first.Database, Table: first.Table, Tag: first.Tag, StartedOn: first.EnqueueStartedAt,
		results: results}
	for _, r := range results {
		f.IDs = append(f.IDs, r.SourceID)
		if r.Tag != f.Tag {
			f.Tag = ""
		}
		if r.EnqueueStartedAt.IsZero() || f.StartedOn.IsZero() {
			f.StartedOn = time.Time{}
		} else if r.EnqueueStartedAt.Before(f.StartedOn) {
			f.StartedOn = r.EnqueueStartedAt
		}
	}
	if !f.StartedOn.IsZero() {
		f.StartedOn = f.StartedOn.Add(-startMargin)
	}
	return f
}
