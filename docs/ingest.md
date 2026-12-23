# Ingest

Call `IngestStream` or `IngestFile` once per source: one request, one outcome; the server batches.

```go
for _, path := range paths {
    if _, err := ic.IngestFile(ctx, database, "MyTable", path, source.IngestionFormatCSV, ingestclient.IngestOptions{}); err != nil {
        log.Printf("%s: %v", path, err) // go on with the next source
    }
}
```

- Any 2xx is success. `SubmissionStatus` is `completed` (200, committed) or `queued` (202, stored for later; the
  server queues above about 16 MiB or when it has no batch room; with `AckBeforePublication`, also
  [committed but maybe not visible yet](#answer-before-publication)). A 202 is final: sending it again ingests twice.
- A body over the server's limit gets a 413 from the server; the `*IngestError` carries it. Every request carries
  `Content-Length`. To send fewer requests, pack more rows per payload.
- An empty source fails before sending: `*IngestError`, `Ingest rejected: data payload is empty`, `OriginClient`.
- A source that cannot be opened or read fails that call only. The client reads your reader and never closes it; a
  read stream cannot be sent again, a file can.
- Parquet is not supported (the engine returns 501). Avro is sent as is.
- JSON: `IngestionFormatJSON`, `IngestionFormatMultiJSON` and `IngestionFormatJSONL` are read alike: one object per line,
  or one array of objects (the array may be pretty-printed). An object that spans several lines outside an array is not
  read as an object: the engine stores it as a row with every column null, and the ingest still answers success, for
  `multijson` too. Write one object per line, or wrap the objects in an array, and check the row
  count after the first ingest of a new file.
- A token provider failure is the provider's error, wrapped with `%w`; your cancellation is the context error.
- Only a 429 is sent again, which can store the data twice ([Retries](errors.md#retries)).

### Compression

The client gzips the payload at the fastest level unless it is Avro or declared as already compressed. The body is
about 0.3 % larger than at the default level, and an ingest runs about 2.3 times faster (a 30 MB CSV); to send a
smaller body, gzip it yourself and declare it. It never inspects the bytes: undeclared gzipped data is gzipped twice
and the engine parses gzip as your format.

| Payload | Declare | Sent as |
|---|---|---|
| Text or JSON | nothing | gzipped |
| Avro | nothing | unchanged |
| A stream already gzip | `source.SourceOptions{Compression: source.CompressionGZip}` | unchanged |
| A file ending in `.gz` | nothing: `NewFileSource` reads the extension | unchanged |

On a file, `SourceOptions.Compression` overrides the extension; `CompressionNone` means "not compressed", so it is
gzipped. Example: [samples/quickstart](../samples/quickstart/main.go).

### Answer before publication

A table with a unique key takes new records in two steps: the ingestion commits them, then the table publishes them
(makes them visible to queries and hides the older records they replace). By default a call returns after both. With
`IngestOptions{AckBeforePublication: true}` it returns once the data is committed:

- The result is `queued`, also for a table without a unique key. The records may not be visible yet; they are published
  shortly after.
- A delayed or failed publication is not reported and writes no status row, so a wait does not apply: query the table
  to see the records.
- The server can still queue the call (a large upload, no batch room). The data is then stored, not yet committed, and
  only a failure of it leaves a lasting status row. The result does not say which happened.
- The SDK checks nothing. The engine may refuse the option with some `Tracking` levels: the call then fails with an
  `*IngestError` carrying its 400 and its message, which says why.
- An engine build that predates the option ignores it and answers after publication (`completed`).

### Tracking an ingest

| | Source id | Request id | Tag |
|---|---|---|---|
| Names | the data | one HTTP request | a job (a group of sources) |
| Set by | `SourceOptions.SourceID`, else a random UUID | `IngestOptions.ClientRequestID`, else `EBGO.ingest;<uuid>` per request | `IngestOptions.Tag` |
| Sent as | the `id` property | `x-client-request-id` | the `tag` property |
| Status row column | `Id` | `RequestId` | `Tag` |
| Look up with | `IngestionStatusFilter.IDs` | `WaitForIngestionStatus` on `StatusFilterOf(result)` | `IngestionStatusFilter.Tag` |

`IngestOptions.Tracking` picks which outcomes get a row in the status:

| `Tracking` | Failure | Success answered 202 (queued) | Success answered 200 (inline) |
|---|---|---|---|
| `TrackingFailuresOnly` (default, also `""`) | row | no row | no row |
| `TrackingFailuresAndQueued` | row | row | no row |
| `TrackingFull` | row | row | row |

Any other value fails the call with an `*IngestError` (no status, no request id) before anything is sent.

The source id and request id come back on `IngestionResult` and `*IngestError` (a failure before sending has no
request id); the tag is only what you set. One source
id can carry many request ids, one per attempt. A tag is any text, sent as given and never logged; the SDK checks no length or character (the engine does), and a
tag the engine refuses (today: over 256 characters) fails the ingest call as a service error with status 400; a status query or wait by tag just sends it (the limit is the ingest call's), and the service decides. The one thing the
SDK refuses itself is text that is not valid UTF-8, which cannot be sent unchanged and is never replaced: the call fails
before any request with a client error, no status, and the message `Ingest rejected: tag must be text that is valid Unicode`
(a status query or wait by tag refuses it the same way; the tag is never shown). A client request id is trimmed, printable ASCII, at most 1024 characters; use a new one per call, or a wait
can end on another attempt's row. Anything else to find later (host, version) goes inside one of them.

```go
res, err := ic.IngestStream(ctx, database, "Events", src,
    ingestclient.IngestOptions{Tag: "nightly-2026-11-03", Tracking: ingestclient.TrackingFull, ClientRequestID: traceID})

// The state now, one entry per id; 0 is the default 30 s lookup deadline. The filter of a result narrows by its id, its
// tag and a start five minutes before the server took it.
entries, err := ic.QueryIngestionStatus(ctx, ingestclient.StatusFilterOf(res), 0)
if err == nil && entries[0].Status == ingestclient.IngestionStateInProgress {
    log.Print("queued: ", entries[0].SourceKind) // inline, queued for size, queued for throttling
}

// Or wait: first poll after 10 s, every 10 s until 30 s, then every 20 s, for at most 5 minutes. Keep the results of a
// batch and wait once: each poll is one command per table for up to 100 pending results.
done, err := ic.WaitForIngestionStatus(ctx, ingestclient.StatusFiltersOf([]ingestclient.IngestionResult{res}),
    ingestclient.IngestionWaitOptions{Timeout: 10 * time.Minute})
if done.TimedOut() {
    log.Print("not settled yet: look it up again later, do not send it again")
}
if row := done.Statuses[0].Latest(); row != nil && row.Status == ingestclient.IngestionStateFailed {
    log.Print(row.FailureDetails.ErrorDetails)
}

// Every request of the job in that table (the table may be qualified: "sales::api::events"). A filter may also name
// ids and a start time.
job := ingestclient.IngestionStatusFilter{Database: database, Table: "Events", Tag: "nightly-2026-11-03"}
entries, err = ic.QueryIngestionStatus(ctx, job, 0)
done, err = ic.WaitForIngestionStatus(ctx, []ingestclient.IngestionStatusFilter{job}, ingestclient.IngestionWaitOptions{})
```

- **What gets a row**: a failure always, a success as the table says. A queued ingest also has an in-progress row
  (`IngestionStateInProgress`) while it waits, as long as the query names its table. For a failure, or a queued ingest
  under `TrackingFailuresAndQueued` or `TrackingFull`, no row means "not yet" or not visible yet (a queued ingest can take
  seconds to hours); for a success the level does not record, no row is the success and never changes once the call was answered with a
  success. A call with no answer (a deadline or a reset) is different: at the default, no row cannot tell a success from a
  request that never arrived, and sending it again may ingest the data twice
  ([Did my ingest land?](../TROUBLESHOOTING.md#did-my-ingest-land)). An id with no
  row reads `IngestionStateNotFound` in the query: it is not a verdict that the request is lost, so do not send the data
  again. Leave `Tracking` at the default unless you need to know how a queued ingest ended. `TrackingFull` is very
  expensive for small payloads: set it only when you need a row for a success answered 200 too. For a large payload
  whose outcome you need, use `TrackingFailuresAndQueued`: it records the queued ones and costs nothing for an inline
  success. To be able to settle a call that gets no answer, send it with `TrackingFull`; for small or frequent ingests, where
  that is too expensive, put a key in the data that lets you drop a duplicate when you query it. The statuses of a wait hold the rows of other requests sent with the same source id too; the query keeps
  only the newest row of each id.
- **The query** sends the read-only `.show ingestion status | where Database=='<db>' and Namespace=='<ns>' and
  Table=='<table>' | where Id == guid(...)` (`Id in (...)` for more ids), then `Tag == ...` and
  `StartedOn >= datetime(...)` when the filter has them, always scoped to one database and table (a qualified
  name is split at the last `::`; the root namespace is pinned too), one request per 100 ids, [retried](errors.md#retries) as a read, under
  `lookupTimeout` (0 is 30 s), with its own request id `EBGO.mgmt;<uuid>`. A filter needs ids, a tag, or both; a start
  time alone is refused. The query sends a start time as given. It answers one entry per id (id, tag, state,
  source kind, and for a failure the error code and text) from the newest row of each; a tag alone answers one entry per
  id found, and one per request sent without an id (the empty id), told apart by its request id. A failure is an `*IngestError` with that request id. A table that also receives queued ingests from another
  flow cannot be queried for in-progress rows: the engine answers 501. A tag used in several tables takes one query per
  table. The command answers only the rows the caller may see.
- **The wait** takes a list of filters and polls them together: one command per filter for every 100 pending ids, and
  only for what is still pending. One wait for a batch costs what one wait for one result does; one wait per result
  costs that many times more. Do not poll the query in a loop. It does not poll at the start: the first poll is after
  `FastInterval` (10 s), then every 10 s until `FastPhase` (30 s), then every `SlowInterval` (20 s), and once at
  `Timeout`. It sends a start time five minutes earlier, so clock skew
  loses no row; a start time later than that, before the first request of the batch, hides those rows and the wait
  times out with them pending. When unsure, leave it out.
  - **By ids** (a filter with `IDs`): an id ends on a terminal row of any request sent with it, so a success that is
    never recorded (`TrackingFailuresOnly`) cannot be told apart. Prefer the filter of the results.
  - **By a tag alone**: it covers requests the server stored for later (202) only; a 200 request, or one answered before
    publication, is not part of it, its outcome is the ingest answer. Each poll counts them (one row, whatever the size of the tag); the wait ends on the first poll with none
    active whose read of the rows finds every request terminal (one still running keeps it polling). None queued: an
    empty result, not timed out. Call it after the ingest calls return, and send with `TrackingFailuresAndQueued` or
    `TrackingFull` (a queued `TrackingFailuresOnly` success leaves no row). Give each request its own source id: a failed
    queued request stays the newest row when its retry under the same id is answered 200, and a re-queued retry is hidden
    while it runs. Use a fresh tag per run: an earlier run's request still in progress keeps the wait open. A row from
    before the `SourceKind` column existed has an empty kind and counts as queued. Without a start time, the first count
    has no bound; the earliest start it answers, less five minutes, bounds the later commands of that call.
  - **From results** (`StatusFiltersOf`, one filter per table): each ends when it has a terminal row (`Succeeded` or
    `Failed`) of its own request, or at `Timeout`, which is not an error: `Pending` lists the rest; a row in any other state, an in-progress one included,
  stays in the status but does not end the wait. Look pending values up later, do not resend. It refuses a result sent
  with `TrackingFailuresOnly` (no status, `OriginClient`), since its success is never recorded. A result answered `queued`, sent with
  `TrackingFailuresAndQueued` or `TrackingFull`, is polled. One answered `completed` is already settled at every level,
  `TrackingFull` included: the call said the data is in, so it is not polled, never in `Pending`, and its status has no
  rows; that is success. To read the row of a `TrackingFull` success, query by its source id
  (`IngestionStatusFilter{IDs: ...}`). A list of only such results sends no request.
  On a server that does not store the client request id, a wait on a result runs to its timeout.
  Each poll may take `LookupTimeout`, the [retries](errors.md#retries) of its commands included; a retry's wait cut by `Timeout` is a
  timed-out wait. A failed poll ends the wait with an `*IngestError` and no partial result, and nothing is
  lost in the engine: wait again on the same results, and the rows already written are found at once. Settings, zero for default:

  ```go
  ingestclient.IngestionWaitOptions{
      Timeout:      30 * time.Minute, // default 5 minutes
      FastInterval: time.Second,      // default 10 s, at least 1 s
      FastPhase:    time.Minute,      // default 30 s
      SlowInterval: 30 * time.Second, // default 20 s, at least 1 s
  }
  ```

- **Retrying yourself** after a failure or an unknown outcome (never after a 202): prefer a new source id per attempt, grouped
  by a tag. With the same source id, wait on the result: the wait ends only on a row of its own request, not on an earlier
  attempt's.
- An ingest is in `.show ingestion status`, not `.show commands-and-queries`. By request id:
  `.show ingestion status | where RequestId == "<id>"` through the query client.

Log lines of the query and the wait: [TROUBLESHOOTING.md](../TROUBLESHOOTING.md#status-query-and-wait).
