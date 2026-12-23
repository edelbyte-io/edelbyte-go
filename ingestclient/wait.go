package ingestclient

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/internal/lifecycle"
)

// IngestionWaitOptions are the settings of a status wait. It does not poll at the start: it polls first after
// FastInterval, then every FastInterval until FastPhase has passed, then every SlowInterval, and once more at Timeout. A
// zero field takes its default; a negative one, or an interval under 1 s, is an error before any request.
type IngestionWaitOptions struct {
	// Timeout is the whole wait; reaching it is a normal return. Default 5 min.
	Timeout time.Duration
	// LookupTimeout is the deadline of one poll, its retries included, cut to the time left in the wait (the poll at the timeout gets all
	// of it). Default 30 s.
	LookupTimeout time.Duration
	// FastInterval is the pause before the first poll and during the fast phase. Default 10 s; at least 1 s.
	FastInterval time.Duration
	// FastPhase is how long the fast interval applies. Default 30 s. To poll slowly from the start, set FastInterval
	// to SlowInterval.
	FastPhase time.Duration
	// SlowInterval is the pause after the fast phase. Default 20 s; at least 1 s.
	SlowInterval time.Duration
}

const (
	defaultWaitTimeout  = 5 * time.Minute
	defaultFastInterval = 10 * time.Second
	defaultFastPhase    = 30 * time.Second
	defaultSlowInterval = 20 * time.Second
	minWaitInterval     = time.Second
)

const waitNeedsTrackingText = "Ingest status wait needs tracking failuresAndQueued or full: a success of a request tracked with failuresOnly is never recorded"

// withDefaults fills the zero fields and checks the rest.
func (o IngestionWaitOptions) withDefaults() (IngestionWaitOptions, error) {
	for _, f := range []struct {
		name string
		v    *time.Duration
		def  time.Duration
		min  time.Duration
	}{
		{"Timeout", &o.Timeout, defaultWaitTimeout, 0},
		{"LookupTimeout", &o.LookupTimeout, defaultLookupTimeout, 0},
		{"FastInterval", &o.FastInterval, defaultFastInterval, minWaitInterval},
		{"FastPhase", &o.FastPhase, defaultFastPhase, 0},
		{"SlowInterval", &o.SlowInterval, defaultSlowInterval, minWaitInterval},
	} {
		if *f.v == 0 {
			*f.v = f.def
		}
		if *f.v < 0 || *f.v < f.min {
			return o, fmt.Errorf("edelbyte: ingest: IngestionWaitOptions.%s is %s, must be at least %s", f.name, *f.v,
				max(f.min, time.Nanosecond))
		}
	}
	return o, nil
}

// IngestionWaitResult is what a status wait returns. A timed-out wait is not an error: a pending value is a
// queued request sent with tracking full or failuresAndQueued that has not settled yet. Look it up again later; sending it again ingests it twice.
type IngestionWaitResult struct {
	// Statuses has one status per value waited on, filter by filter in the order given: the ids or results of a filter in
	// their order, the requests a tag alone found in no promised order.
	Statuses []IngestionStatus
	// Pending has the statuses still without a terminal row (Succeeded or Failed), in the same order. For a result
	// only a row of its own request counts, so a status with an earlier attempt's rows, or with a row of its own
	// request in another state (an in-progress row of a queued request, for one), can be pending.
	Pending []IngestionStatus

	timedOut bool
}

// TimedOut reports whether the wait ended at its timeout still open: with a value pending, with a queued request found
// still running by the last read of a tag alone, or with the timeout cutting a poll before any read answered. At the
// last poll the read decides: a read that finds every request terminal is not timed out.
func (r IngestionWaitResult) TimedOut() bool { return r.timedOut || len(r.Pending) > 0 }

// WaitForIngestionStatus waits on every filter at once, until each has its terminal rows (Succeeded or Failed) or until
// opts.Timeout. Each poll sends one command per filter and 100 pending ids, and asks only for what is still pending;
// nothing is ingested again. No filters is an empty result, with nothing sent. Each filter is checked as
// QueryIngestionStatus checks it, before any request.
//
//   - Ids: an id ends on a terminal row of any request sent with it.
//   - A tag alone: covers requests the server stored for later (202) only; a 200 request, or one answered before
//     publication, is not part of it, its outcome is the ingest answer.
//     Each poll sends one count of them. Once none is active, the rows are read (the newest attempt of each id decides)
//     and the wait ends when every request found is terminal; a read that finds one still running keeps it polling.
//     Nothing queued: an empty result, not timed out. At the timeout the rows are read once more and that read decides.
//     Call it after the ingest calls return, with TrackingFailuresAndQueued or TrackingFull, one source id per request and
//     a fresh tag per run: a failed queued request stays the newest row when its retry under the same id is answered 200,
//     and a re-queued retry is hidden while it runs. Without StartedOn, the first start the count finds bounds every
//     later command, five minutes earlier.
//   - From results (StatusFiltersOf): a result sent with TrackingFailuresOnly, or with no level or one outside the
//     three, is an *IngestError before any request, with no status: its success is never recorded. A result answered
//     completed is settled at every level, TrackingFull included: not polled, never pending, with no rows (look its row up
//     by source id). A queued result is polled and ends only on a row of its own request.
//
// A start time is sent five minutes earlier, so clock skew loses no row; one from StatusFiltersOf already is. A poll that
// fails or passes its LookupTimeout ends the wait with that poll's *IngestError; a cancelled ctx ends it with the
// context error. Each command of a poll is sent again as a read (WithRetryPolicy), within the poll's LookupTimeout; a
// failed poll is not repeated.
func (c *DirectIngestClient) WaitForIngestionStatus(ctx context.Context, filters []IngestionStatusFilter,
	opts IngestionWaitOptions) (IngestionWaitResult, error) {
	groups := make([]*waitGroup, 0, len(filters))
	tagGiven, startGiven := false, false
	for _, f := range filters {
		target, ids, ie := checkFilter(f)
		if ie != nil {
			return IngestionWaitResult{}, ie
		}
		groups = append(groups, newWaitGroup(f, target, ids))
		tagGiven = tagGiven || f.Tag != ""
		startGiven = startGiven || !f.StartedOn.IsZero()
	}
	for _, f := range filters {
		for _, r := range f.results {
			if r.Tracking != TrackingFailuresAndQueued && r.Tracking != TrackingFull {
				return IngestionWaitResult{}, &IngestError{local: true, silent: true, Message: waitNeedsTrackingText}
			}
		}
	}
	if len(groups) == 0 {
		return IngestionWaitResult{}, nil
	}
	return c.await(ctx, groups, opts, tagGiven, startGiven)
}

// waitGroup is one filter's part of a wait: its values and the start bound of its commands. A tag alone (byTag) counts
// the queued requests of the tag on every poll, and its values are what the rows read last found; with no start time
// it has no bound until its first count answers, and takes one then, within this wait only.
type waitGroup struct {
	target scope
	values []*statusValue
	tag    string
	// bound: commands ask only for rows started at or after it; zero for none.
	bound time.Time
	byTag bool
	// settled (a tag alone): a read found every newest attempt terminal, so it is not polled again.
	settled bool
}

func newWaitGroup(f IngestionStatusFilter, target scope, ids []uuid.UUID) *waitGroup {
	g := &waitGroup{target: target, tag: f.Tag}
	if len(f.results) > 0 {
		// A start time from results is already widened.
		g.values, g.bound = resultValues(f.results), f.StartedOn
		return g
	}
	if !f.StartedOn.IsZero() {
		g.bound = f.StartedOn.Add(-startMargin)
	}
	for _, id := range ids {
		g.values = append(g.values, &statusValue{id: id})
	}
	g.byTag = len(ids) == 0
	return g
}

// commandTerms are the terms of every command of the group, in the order they are sent: the tag, for a tag alone the
// queued term, then the start bound.
func (g *waitGroup) commandTerms() []string {
	if g.byTag {
		return slices.Concat(terms(g.tag, time.Time{}), []string{queuedTerm}, terms("", g.bound))
	}
	return terms(g.tag, g.bound)
}

// open reports whether the group still needs polls: a tag alone until a read has settled it, else a value is pending.
func (g *waitGroup) open() bool {
	if g.byTag {
		return !g.settled
	}
	return slices.ContainsFunc(g.values, func(v *statusValue) bool { return !v.done() })
}

// pollKind is which poll of the schedule a poll is.
type pollKind int

const (
	pollRegular pollKind = iota
	// pollFinal is the poll at the timeout: a tag alone reads its rows then, whatever it counted.
	pollFinal
)

// pollGroups runs one poll: per group, one count command for a tag alone (and sometimes a read of its rows), else one
// command per 100 pending ids.
func (c *DirectIngestClient) pollGroups(ctx context.Context, groups []*waitGroup, kind pollKind,
	onRequest func(requestID, database string)) error {
	for _, g := range groups {
		if !g.open() {
			continue
		}
		if g.byTag {
			if err := c.countPoll(ctx, g, kind, onRequest); err != nil {
				return err
			}
			continue
		}
		pending := slices.DeleteFunc(slices.Clone(g.values), (*statusValue).done)
		if err := c.pollScope(ctx, g.target, pending, g.commandTerms(), onRequest); err != nil {
			return err
		}
	}
	return nil
}

// countPoll is one poll of a tag alone: one count command, and sometimes one read of the rows.
//
//  1. Count the queued requests of the tag: Total, how many are Active (no outcome yet) and the earliest StartedOn.
//  2. The first start answered bounds every later command, five minutes earlier. It is set once.
//  3. None active, or the final poll: read the rows (the newest attempt of each id decides), unless nothing was queued
//     at all (Total 0). Each read replaces the last.
//  4. The group settles only when that read found every attempt terminal. A read that finds one still running (a retry
//     started after the count) leaves the wait open for the next poll; at the final poll the read decides.
func (c *DirectIngestClient) countPoll(ctx context.Context, g *waitGroup, kind pollKind,
	onRequest func(requestID, database string)) error {
	answer, err := c.sendCount(ctx, g.target, g.commandTerms(), onRequest)
	if err != nil {
		return err
	}
	if g.bound.IsZero() && !answer.startedOn.IsZero() {
		g.bound = answer.startedOn.Add(-startMargin)
	}

	noneActive := answer.active == 0
	readRows := (noneActive || kind == pollFinal) && answer.total > 0
	// Never the tag.
	c.logger().DebugContext(ctx, "edelbyte: ingestion status tag counted", "queued", answer.total, "active", answer.active,
		"reading", readRows)
	if readRows {
		if err := c.readTag(ctx, g, onRequest); err != nil {
			return err
		}
	}

	// After the read, and only when it found every newest attempt terminal: a read cut by the timeout, or one that found
	// an attempt still running, leaves the group open.
	g.settled = (noneActive || readRows) && !slices.ContainsFunc(g.values, func(v *statusValue) bool { return !v.done() })
	return nil
}

// await polls on the schedule of IngestionWaitOptions, first after FastInterval. Each poll runs under LookupTimeout,
// cut to the time left except for the final poll at the timeout.
//
//   - A poll cut by the wait's timeout ends the wait normally, with what it has.
//   - A poll that passes its own deadline ends the wait with an *IngestError (no status, that poll's request id).
//   - A poll that fails ends the wait with its own error, unchanged. Its commands were already retried.
func (c *DirectIngestClient) await(ctx context.Context, groups []*waitGroup, opts IngestionWaitOptions,
	tagGiven, startGiven bool) (IngestionWaitResult, error) {
	o, err := opts.withDefaults()
	if err != nil {
		return IngestionWaitResult{}, err
	}
	rctx, release, err := c.life.Begin(ctx)
	if err != nil {
		return IngestionWaitResult{}, closedRefusal()
	}
	defer release()

	// In filter order; a tag's values grow as its polls find requests.
	values := func() []*statusValue {
		var all []*statusValue
		for _, g := range groups {
			all = append(all, g.values...)
		}
		return all
	}
	open := func() bool { return slices.ContainsFunc(groups, (*waitGroup).open) }
	log := c.logger()
	log.DebugContext(ctx, "edelbyte: ingestion status wait started", "filters", len(groups), "values", len(values()),
		"tag", given(tagGiven), "startedOn", given(startGiven), "timeout", o.Timeout, "fastInterval", o.FastInterval,
		"fastPhase", o.FastPhase, "slowInterval", o.SlowInterval)
	start := time.Now()
	elapsed := func() time.Duration { return time.Since(start) }
	// Fast while a row is most likely (an inline ingest, a short queue), slow after. The last pause ends at the
	// timeout, where one final poll runs.
	next := func(at time.Duration) (time.Duration, bool) {
		interval := o.SlowInterval
		if at < o.FastPhase {
			interval = o.FastInterval
		}
		if at+interval >= o.Timeout {
			return o.Timeout - at, true
		}
		return interval, false
	}
	seen := map[*statusValue]bool{}
	for _, v := range values() {
		if v.done() {
			seen[v] = true
		}
	}
	pause, final := next(0)
	polls := 0
	var requestID, database string
	for open() {
		// No poll at the start: rows lag the ingest answer.
		timer := time.NewTimer(pause)
		select {
		case <-rctx.Done():
			timer.Stop()
			return IngestionWaitResult{}, c.lookupCut(ctx, rctx, requestID, database, 0, rctx.Err())
		case <-timer.C:
		}
		left := o.Timeout - elapsed()
		// A pause that ended late: this poll runs at the timeout, so it is the final one.
		if left <= 0 {
			final = true
		}
		cutByWait := !final && left <= o.LookupTimeout
		limit := o.LookupTimeout
		if cutByWait {
			limit = left
		}
		polls++
		sentAt := elapsed()
		pctx, cancel := context.WithTimeout(rctx, o.LookupTimeout)
		if cutByWait {
			// A cancel, not a deadline: the end of the wait cuts a retry's wait but does not fail it.
			defer time.AfterFunc(left, cancel).Stop()
		}
		kind := pollRegular
		if final {
			kind = pollFinal
		}
		err := c.pollGroups(pctx, groups, kind, func(id, db string) { requestID, database = id, db })
		cut := pctx.Err() != nil
		cancel()
		if err != nil {
			// A failure of the poll itself is kept, whatever came after, unless the caller cancelled. Else the caller's
			// cancellation or a closed client; else any other error, unchanged; else a deadline.
			if ctx.Err() == nil && isLookupFailure(err) {
				return IngestionWaitResult{}, err
			}
			if ctx.Err() != nil || lifecycle.Closed(rctx) {
				return IngestionWaitResult{}, c.lookupCut(ctx, rctx, requestID, database, limit, err)
			}
			if !cut {
				return IngestionWaitResult{}, err
			}
			if cutByWait {
				log.DebugContext(ctx, "edelbyte: ingestion status poll cut by the wait's timeout", "poll", polls,
					"at", sentAt, "requestId", requestID)
				break
			}
			return IngestionWaitResult{}, c.lookupCut(ctx, rctx, requestID, database, o.LookupTimeout, err)
		}
		var found []*statusValue
		pending := 0
		for _, v := range values() {
			switch {
			case !v.done():
				pending++
			case !seen[v]:
				seen[v] = true
				found = append(found, v)
			}
		}
		answeredAt := elapsed()
		done := final || !open() || answeredAt >= o.Timeout
		if !done {
			pause, final = next(answeredAt)
		}
		c.logPoll(ctx, polls, sentAt, answeredAt, requestID, found, pending, done, pause)
		if done {
			break
		}
	}
	all := values()
	result := IngestionWaitResult{Statuses: statuses(all), timedOut: open()}
	for i, v := range all {
		if !v.done() {
			result.Pending = append(result.Pending, result.Statuses[i])
		}
	}
	log.DebugContext(ctx, "edelbyte: ingestion status wait ended", "at", elapsed(), "polls", polls,
		"found", len(all)-len(result.Pending), "pending", len(result.Pending), "timedOut", result.TimedOut())
	return result, nil
}

// given is how the trace names a value it never logs: given or none.
func given(set bool) string {
	if set {
		return "given"
	}
	return "none"
}

// logPoll writes the debug lines of one poll and of each value it found; the row times are the engine's (UTC). The
// tag is never logged.
func (c *DirectIngestClient) logPoll(ctx context.Context, poll int, sentAt, answeredAt time.Duration, requestID string,
	found []*statusValue, pending int, last bool, next time.Duration) {
	log := c.logger()
	attrs := []any{"poll", poll, "at", sentAt, "answeredAt", answeredAt, "requestId", requestID,
		"found", len(found), "pending", pending}
	if !last {
		attrs = append(attrs, "next", next)
	}
	log.DebugContext(ctx, "edelbyte: ingestion status poll", attrs...)
	for _, v := range found {
		row := v.match()
		status := string(row.Status)
		if row.OtherStatus != "" {
			status = row.OtherStatus
		}
		log.DebugContext(ctx, "edelbyte: ingestion status seen", "sourceId", v.id, "poll", poll, "status", status,
			"rowRequestId", row.RequestID, "startedOn", row.StartedOn, "duration", row.Duration,
			"endedOn", row.StartedOn.Add(row.Duration))
	}
}
