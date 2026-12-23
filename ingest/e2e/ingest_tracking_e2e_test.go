package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/ingestclient"
)

// Tracking an ingest against a live cluster: a fully tracked ingest is waited on and found by its result and its tag,
// and an ingest into a missing table leaves a failed row under its source id. Skipped unless EDELBYTE_CLUSTER_URL is
// set.

func trackingCSV() *source.StreamSource {
	return source.NewStreamSource(strings.NewReader("1,alice\n2,bob\n"), source.IngestionFormatCSV, source.SourceOptions{})
}

// liveWait polls every 1 s, then every 2 s after 30 s, so a live test does not wait out the production pace; zero
// timeout is the default.
func liveWait(timeout time.Duration) ingestclient.IngestionWaitOptions {
	return ingestclient.IngestionWaitOptions{Timeout: timeout, FastInterval: time.Second, FastPhase: 30 * time.Second,
		SlowInterval: 2 * time.Second}
}

func TestTrackedIngestIsFoundByTheWaitItsResultAndItsTag(t *testing.T) {
	ctx := context.Background()
	ic, qc := newClients(t)
	tbl := uniqueTable(t, "tracking")
	createTable(t, ctx, qc, tbl)
	tag := "e2e-" + uuid.NewString()

	res, err := ic.IngestStream(ctx, testDB(), tbl, trackingCSV(), ingestclient.IngestOptions{Tag: tag, Tracking: ingestclient.TrackingFull})
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	// A completed result is settled at every level, full included: the wait returns at once with no rows. The row of a
	// full success is read by waiting on its source id.
	start := time.Now()
	waited, err := ic.WaitForIngestionStatus(ctx, ingestclient.StatusFiltersOf([]ingestclient.IngestionResult{res}), liveWait(2*time.Minute))
	if err != nil || waited.TimedOut() || len(waited.Pending) != 0 || waited.Statuses[0].HasRows() || time.Since(start) >= 5*time.Second {
		t.Fatalf("wait on the result: %v, %+v, took %s, want settled at once with no rows", err, waited, time.Since(start))
	}
	waited, err = ic.WaitForIngestionStatus(ctx, []ingestclient.IngestionStatusFilter{{Database: testDB(), Table: tbl, IDs: []uuid.UUID{res.SourceID}}},
		liveWait(2*time.Minute))
	if err != nil || waited.TimedOut() {
		t.Fatalf("wait on the id: %v, timed out %v", err, waited.TimedOut())
	}
	row := terminalRow(waited.Statuses[0], res.RequestID)
	if row == nil || row.Status != ingestclient.IngestionStateSucceeded || row.ID != res.SourceID || row.Tag != tag {
		t.Fatalf("row of the request = %+v", row)
	}

	entries, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: testDB(), Table: tbl, IDs: []uuid.UUID{res.SourceID}}, 0)
	if err != nil || len(entries) != 1 || entries[0].Status != ingestclient.IngestionStateSucceeded || entries[0].Tag != tag {
		t.Fatalf("query by id: %v %+v", err, entries)
	}
	byTag, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: testDB(), Table: tbl, Tag: tag}, 0)
	if err != nil || !slices.ContainsFunc(byTag, func(e ingestclient.IngestionStatusEntry) bool { return e.ID == res.SourceID }) {
		t.Fatalf("query by tag: %v %+v", err, byTag)
	}

	// The filter of the result narrows by its id, tag and start, and finds its own row by the query and the wait.
	if res.Tag != tag || res.EnqueueStartedAt.IsZero() {
		t.Fatalf("result tag %q, enqueue start %s", res.Tag, res.EnqueueStartedAt)
	}
	entries, err = ic.QueryIngestionStatus(ctx, ingestclient.StatusFilterOf(res), 0)
	if err != nil || len(entries) != 1 || entries[0].Status != ingestclient.IngestionStateSucceeded {
		t.Fatalf("query by the result's filter: %v %+v", err, entries)
	}
	// A tag alone covers queued requests only: this one was answered 200, so the wait has nothing to wait for.
	waited, err = ic.WaitForIngestionStatus(ctx, []ingestclient.IngestionStatusFilter{{Database: testDB(), Table: tbl, Tag: tag}},
		liveWait(2*time.Minute))
	if err != nil || waited.TimedOut() || len(waited.Statuses) != 0 {
		t.Fatalf("wait by tag: %v, timed out %v, statuses %+v", err, waited.TimedOut(), waited.Statuses)
	}
	// The engine takes every start-time term, and a bound after the request leaves it out.
	before := res.EnqueueStartedAt.Add(-5 * time.Minute)
	for _, f := range []ingestclient.IngestionStatusFilter{
		{Database: testDB(), Table: tbl, Tag: tag, StartedOn: before},
		{Database: testDB(), Table: tbl, IDs: []uuid.UUID{res.SourceID}, StartedOn: before},
		{Database: testDB(), Table: tbl, IDs: []uuid.UUID{res.SourceID, uuid.New()}, Tag: tag, StartedOn: before},
	} {
		got, err := ic.QueryIngestionStatus(ctx, f, 0)
		if err != nil || !slices.ContainsFunc(got, func(e ingestclient.IngestionStatusEntry) bool {
			return e.ID == res.SourceID && e.Status == ingestclient.IngestionStateSucceeded
		}) {
			t.Fatalf("query %+v: %v %+v", f, err, got)
		}
	}
	later, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: testDB(), Table: tbl,
		IDs: []uuid.UUID{res.SourceID}, StartedOn: time.Now().Add(time.Hour)}, 0)
	if err != nil || len(later) != 1 || later[0].Status != ingestclient.IngestionStateNotFound {
		t.Fatalf("query bounded after the request: %v %+v", err, later)
	}

	// A caller's request id is the result's request id and the status row's.
	id := "e2e-" + uuid.NewString()
	own, err := ic.IngestStream(ctx, testDB(), tbl, trackingCSV(), ingestclient.IngestOptions{Tracking: ingestclient.TrackingFull, ClientRequestID: id})
	if err != nil || own.RequestID != id {
		t.Fatalf("ingest with a request id: %v, request id %q, want %q", err, own.RequestID, id)
	}
	waited, err = ic.WaitForIngestionStatus(ctx, []ingestclient.IngestionStatusFilter{{Database: testDB(), Table: tbl, IDs: []uuid.UUID{own.SourceID}}},
		liveWait(2*time.Minute))
	if err != nil || waited.TimedOut() || !containsRequest(waited.Statuses[0].Rows, id) {
		t.Fatalf("wait on the caller's id: %v, timed out %v, rows %+v", err, waited.TimedOut(), waited.Statuses[0].Rows)
	}
}

func TestIngestIntoAMissingTableLeavesAFailedRow(t *testing.T) {
	ctx := context.Background()
	ic, _ := newClients(t)
	src := trackingCSV()
	missing := "missing_" + uuid.NewString()[:8]
	if _, err := ic.IngestStream(ctx, testDB(), missing, src, ingestclient.IngestOptions{}); err == nil {
		t.Fatal("an ingest into a missing table succeeded")
	}
	// A failed ingest returns no result to wait on: its failed row is read with the query (a failure always gets a row).
	var entry ingestclient.IngestionStatusEntry
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(time.Second) {
		entries, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: testDB(), Table: missing, IDs: []uuid.UUID{src.SourceID()}}, 0)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		if entry = entries[0]; entry.Status == ingestclient.IngestionStateFailed || time.Now().After(deadline) {
			break
		}
	}
	if entry.Status != ingestclient.IngestionStateFailed || entry.ErrorCode == "" {
		t.Fatalf("entry = %+v, want Failed with an error code", entry)
	}
}

// terminalRow is the newest terminal row (Succeeded or Failed) of the request, or nil: a row in another state may
// sit beside it, and a retried request can leave an earlier attempt's row under the same request id. The rows are
// newest first.
func terminalRow(st ingestclient.IngestionStatus, requestID string) *ingestclient.IngestionStatusRow {
	for i, r := range st.Rows {
		if r.RequestID == requestID && (r.Status == ingestclient.IngestionStateSucceeded || r.Status == ingestclient.IngestionStateFailed) {
			return &st.Rows[i]
		}
	}
	return nil
}

func containsRequest(rows []ingestclient.IngestionStatusRow, requestID string) bool {
	for _, r := range rows {
		if r.RequestID == requestID {
			return true
		}
	}
	return false
}

// countingTransport counts the status lookups a client sends.
type countingTransport struct {
	base    http.RoundTripper
	lookups atomic.Int32
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if strings.HasSuffix(r.URL.Path, "/v1/rest/mgmt") {
		c.lookups.Add(1)
	}
	return c.base.RoundTrip(r)
}

// randomCSV is rows of (id, base64 of random bytes), about size bytes. Random data keeps gzip from shrinking it much,
// so the body stays large enough for the gateway to queue it.
func randomCSV(t *testing.T, size int) []byte {
	t.Helper()
	var b bytes.Buffer
	raw := make([]byte, 72)
	for i := 0; b.Len() < size; i++ {
		if _, err := rand.Read(raw); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%d,%s\n", i, base64.StdEncoding.EncodeToString(raw))
	}
	return b.Bytes()
}

// ingestUntilQueued grows the payload from 24 MiB, doubling up to 96 MiB, until the gateway answers queued (202), and
// skips the test when it never does.
func ingestUntilQueued(t *testing.T, ctx context.Context, ic *ingestclient.DirectIngestClient, tbl string,
	opts ingestclient.IngestOptions) ingestclient.IngestionResult {
	t.Helper()
	for size := 24 << 20; ; size *= 2 {
		src := source.NewStreamSource(bytes.NewReader(randomCSV(t, size)), source.IngestionFormatCSV, source.SourceOptions{})
		res, err := ic.IngestStream(ctx, testDB(), tbl, src, opts)
		if err != nil {
			t.Fatalf("ingest of %d MiB: %v", size>>20, err)
		}
		t.Logf("%d MiB raw: %s (request %s)", size>>20, res.SubmissionStatus, res.RequestID)
		if res.SubmissionStatus == ingestclient.IngestSubmissionStatusQueued {
			return res
		}
		if size >= 96<<20 {
			t.Skip("the gateway never queued an upload of up to 96 MiB raw: queueing is off or its threshold is higher")
		}
	}
}

// A large upload is queued (202) and its outcome settles later: the wait polls until the row of its own request is
// there. The test grows the payload until the gateway queues it, and skips when it never does.
func TestQueuedIngestSettlesThroughTheWait(t *testing.T) {
	ctx := context.Background()
	_, qc := newClients(t)
	tbl := uniqueTable(t, "queued")
	createTable(t, ctx, qc, tbl)

	counter := &countingTransport{base: http.DefaultTransport.(*http.Transport).Clone()}
	opts := []ingestclient.ClientOption{ingestclient.WithHTTPClient(&http.Client{Transport: counter})}
	if token := os.Getenv("EDELBYTE_TOKEN"); token != "" {
		opts = append(opts, ingestclient.WithToken(token))
	}
	ic, err := ingestclient.NewDirectIngestClient(clusterURL(t), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	res := ingestUntilQueued(t, ctx, ic, tbl, ingestclient.IngestOptions{Tracking: ingestclient.TrackingFull})

	start := time.Now()
	waited, err := ic.WaitForIngestionStatus(ctx, ingestclient.StatusFiltersOf([]ingestclient.IngestionResult{res}), liveWait(0))
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if waited.TimedOut() {
		t.Fatalf("not settled after %s and %d polls: a queued ingest can take longer on a busy cluster", time.Since(start),
			counter.lookups.Load())
	}
	row := terminalRow(waited.Statuses[0], res.RequestID)
	if row == nil || row.Status != ingestclient.IngestionStateSucceeded {
		t.Fatalf("row of the request = %+v", row)
	}
	t.Logf("settled after %s and %d polls; the engine took %s", time.Since(start), counter.lookups.Load(), row.Duration)
	if n := counter.lookups.Load(); n < 2 {
		t.Errorf("%d polls: a queued ingest should not have its row on the first poll", n)
	}
}

// A tag wait counts queued requests only. An inline request that failed and was retried with the same id and answered
// 200 leaves a Failed row that nothing replaces (a 200 under failuresAndQueued writes none): the query by tag shows it,
// the wait does not. A queued request of the same tag is found, alone, with and without a start time.
func TestTagWaitLeavesOutInlineRequestsAndFindsTheQueuedOne(t *testing.T) {
	ctx := context.Background()
	ic, qc := newClients(t)
	tbl := uniqueTable(t, "tagwait")
	createTable(t, ctx, qc, tbl)
	tag := "e2e-" + uuid.NewString()
	retryID := uuid.New()
	opts := ingestclient.IngestOptions{Tag: tag, Tracking: ingestclient.TrackingFailuresAndQueued}

	bad := source.NewStreamSource(strings.NewReader("this is not json\n"), source.IngestionFormatJSON, source.SourceOptions{SourceID: retryID})
	if _, err := ic.IngestStream(ctx, testDB(), tbl, bad, opts); err == nil {
		t.Fatal("the ingest of text that is not JSON succeeded")
	}
	good := source.NewStreamSource(strings.NewReader("1,alice\n"), source.IngestionFormatCSV, source.SourceOptions{SourceID: retryID})
	retried, err := ic.IngestStream(ctx, testDB(), tbl, good, opts)
	if err != nil || retried.SubmissionStatus != ingestclient.IngestSubmissionStatusCompleted {
		t.Fatalf("retry: %v, %+v", err, retried)
	}

	// The failed row is recorded a few seconds after the failed call: wait for it by its source id, then compare.
	stale, err := ic.WaitForIngestionStatus(ctx, []ingestclient.IngestionStatusFilter{{Database: testDB(), Table: tbl,
		IDs: []uuid.UUID{retryID}}}, liveWait(time.Minute))
	if err != nil || stale.TimedOut() || stale.Statuses[0].Latest().Status != ingestclient.IngestionStateFailed {
		t.Fatalf("wait by the retried id: %v, %+v", err, stale)
	}
	byTag, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: testDB(), Table: tbl, Tag: tag}, 0)
	if err != nil || len(byTag) != 1 || byTag[0].Status != ingestclient.IngestionStateFailed {
		t.Fatalf("query by tag: %v %+v", err, byTag)
	}
	none, err := ic.WaitForIngestionStatus(ctx, []ingestclient.IngestionStatusFilter{{Database: testDB(), Table: tbl, Tag: tag}}, liveWait(0))
	if err != nil || none.TimedOut() || len(none.Statuses) != 0 {
		t.Fatalf("inline requests are no part of a tag wait: %v, timed out %v, statuses %+v", err, none.TimedOut(), none.Statuses)
	}

	queued := ingestUntilQueued(t, ctx, ic, tbl, ingestclient.IngestOptions{Tag: tag, Tracking: ingestclient.TrackingFailuresAndQueued})
	for _, start := range []time.Time{{}, queued.EnqueueStartedAt} {
		waited, err := ic.WaitForIngestionStatus(ctx, []ingestclient.IngestionStatusFilter{{Database: testDB(), Table: tbl, Tag: tag,
			StartedOn: start}}, liveWait(0))
		if err != nil || waited.TimedOut() || len(waited.Statuses) != 1 {
			t.Fatalf("wait by tag from %s: %v, timed out %v (a busy cluster can take longer than the default 5 minutes), statuses %+v",
				start, err, waited.TimedOut(), waited.Statuses)
		}
		if latest := waited.Statuses[0].Latest(); waited.Statuses[0].ID != queued.SourceID || latest.Status != ingestclient.IngestionStateSucceeded {
			t.Fatalf("status of the queued request = %+v", waited.Statuses[0])
		}
	}
}

// With failuresAndQueued an ingest answered 200 leaves no row, and the wait on it returns at once; one answered 202
// leaves a row when DataIntake settles it, and the wait finds that row.
func TestFailuresAndQueuedLeavesARowForAQueuedIngestAndNoneForAnInlineOne(t *testing.T) {
	ctx := context.Background()
	ic, qc := newClients(t)
	tbl := uniqueTable(t, "levels")
	createTable(t, ctx, qc, tbl)

	inline, err := ic.IngestStream(ctx, testDB(), tbl, trackingCSV(), ingestclient.IngestOptions{Tracking: ingestclient.TrackingFailuresAndQueued})
	if err != nil {
		t.Fatalf("inline ingest: %v", err)
	}
	if inline.SubmissionStatus != ingestclient.IngestSubmissionStatusCompleted || inline.Tracking != ingestclient.TrackingFailuresAndQueued {
		t.Fatalf("inline result = %+v, want completed with failuresAndQueued", inline)
	}
	start := time.Now()
	settled, err := ic.WaitForIngestionStatus(ctx, ingestclient.StatusFiltersOf([]ingestclient.IngestionResult{inline}), ingestclient.IngestionWaitOptions{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("wait on the inline result: %v", err)
	}
	if settled.TimedOut() || len(settled.Pending) != 0 || settled.Statuses[0].HasRows() {
		t.Fatalf("wait on the inline result = %+v, want settled with no rows", settled)
	}
	if time.Since(start) >= 5*time.Second {
		t.Errorf("the wait took %s: a settled result is not polled, so it returns at once", time.Since(start))
	}
	time.Sleep(10 * time.Second)
	entries, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: testDB(), Table: tbl, IDs: []uuid.UUID{inline.SourceID}}, 0)
	if err != nil || entries[0].Status != ingestclient.IngestionStateNotFound {
		t.Fatalf("query of the inline result after 10 s: %v, entries %+v, want NotFound", err, entries)
	}

	queued := ingestUntilQueued(t, ctx, ic, tbl, ingestclient.IngestOptions{Tracking: ingestclient.TrackingFailuresAndQueued})
	waited, err := ic.WaitForIngestionStatus(ctx, ingestclient.StatusFiltersOf([]ingestclient.IngestionResult{queued}), liveWait(0))
	if err != nil {
		t.Fatalf("wait on the queued result: %v", err)
	}
	if waited.TimedOut() {
		t.Fatal("not settled within the default timeout: a busy cluster can take longer")
	}
	row := terminalRow(waited.Statuses[0], queued.RequestID)
	if row == nil || row.Status != ingestclient.IngestionStateSucceeded {
		t.Fatalf("newest terminal row of the queued request = %+v, want Succeeded", row)
	}
	t.Logf("settled: %+v", row)
}

// A queued ingest into a namespaced table is found by the query: in progress with a queued source kind (or already
// settled), then succeeded with the same kind, by its id and by its tag.
func TestQueuedIngestIntoANamespacedTableReadsInProgressThenSucceeded(t *testing.T) {
	ctx := context.Background()
	ic, qc := newClients(t)
	tbl := uniqueTable(t, "ns") + "::queued"
	createTable(t, ctx, qc, tbl)
	tag := `ns "q" ü😀 ` + uuid.NewString()
	res := ingestUntilQueued(t, ctx, ic, tbl, ingestclient.IngestOptions{Tag: tag, Tracking: ingestclient.TrackingFailuresAndQueued})
	ids := []uuid.UUID{res.SourceID}

	before, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: testDB(), Table: tbl, IDs: ids}, 0)
	if err != nil || len(before) != 1 {
		t.Fatalf("query: %v %+v", err, before)
	}
	queued := []ingestclient.IngestionSourceKind{ingestclient.IngestionSourceKindQueuedForSize, ingestclient.IngestionSourceKindQueuedForThrottling,
		ingestclient.IngestionSourceKindQueued}
	switch before[0].Status {
	case ingestclient.IngestionStateInProgress:
		if !slices.Contains(queued, before[0].SourceKind) {
			t.Errorf("in progress with source kind %q, want a queued kind", before[0].SourceKind)
		}
	case ingestclient.IngestionStateSucceeded:
		t.Log("settled before the first query")
	default:
		t.Fatalf("entry = %+v, want InProgress or Succeeded", before[0])
	}

	waited, err := ic.WaitForIngestionStatus(ctx, ingestclient.StatusFiltersOf([]ingestclient.IngestionResult{res}), liveWait(0))
	if err != nil || waited.TimedOut() {
		t.Fatalf("wait: %v, timed out %v", err, waited.TimedOut())
	}
	after, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: testDB(), Table: tbl, IDs: ids}, 0)
	if err != nil || len(after) != 1 || after[0].Status != ingestclient.IngestionStateSucceeded || after[0].Tag != tag {
		t.Fatalf("query after the wait: %v %+v", err, after)
	}
	if before[0].Status == ingestclient.IngestionStateInProgress && after[0].SourceKind != before[0].SourceKind {
		t.Errorf("source kind %q after, %q before", after[0].SourceKind, before[0].SourceKind)
	}
	byTag, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: testDB(), Table: tbl, Tag: tag}, 0)
	if err != nil || len(byTag) != 1 || byTag[0].ID != res.SourceID {
		t.Fatalf("query by tag: %v %+v", err, byTag)
	}
}
