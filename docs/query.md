# Queries

KQL queries and management commands with `queryclient`: one client for many databases, many concurrent calls, streaming results, and read-only execution.

## One client for many databases

One query client and one ingest client per cluster serve every database: the connections and the token are shared,
whatever the number of tenants.

```go
qc, err := queryclient.New(clusterURL, queryclient.WithToken(token)) // no default database
ic, err := ingestclient.NewDirectIngestClient(clusterURL, ingestclient.WithToken(token))

res, err := qc.ExecuteQuery(ctx, "tenant_a", "Events | count", nil)
_, err = qc.ExecuteMgmt(ctx, "tenant_c", ".create database tenant_c", nil) // need not exist yet

ir, err := ic.IngestStream(ctx, "tenant_a", "Events", src, ingestclient.IngestOptions{Tracking: ingestclient.TrackingFull})
done, err := ic.WaitForIngestionStatus(ctx, ingestclient.StatusFiltersOf([]ingestclient.IngestionResult{ir}), ingestclient.IngestionWaitOptions{})
entries, err := ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: "tenant_a", Table: "Events", Tag: "nightly"}, 0) // one entry per request of the job
```

- The database is the argument after `ctx` of `ExecuteQuery`, `ExecuteMgmt`, `ExecuteReadOnly` and
  `ExecuteQueryStreaming`, as in the C# SDK. It is trimmed. A blank one fails with a `*QueryError` (`OriginClient`)
  before a token is fetched or anything is sent; the client has no default database.
- An ingest always names its database and table, and so does a status query; a blank one is an `*IngestError` before
  anything is sent. A wait uses the `Database` and `Table` of each result.
- Names are sent as given (the database of an ingest is trimmed); the SDK checks neither existence nor spelling.
- Cap the calls in flight yourself: [Many concurrent calls](#many-concurrent-calls).

## Many concurrent calls

A few hundred calls in flight on one client share its connections and its token. An ingest builds its whole body in
memory inside the call, so memory is about the calls in flight times the compressed body; capping the calls caps it.
The SDK does not queue calls; it sends a refused one again after a delay ([Retries](errors.md#retries)).

```go
sem := make(chan struct{}, 32) // at most 32 ingests in flight
var wg sync.WaitGroup
for _, src := range sources {
	sem <- struct{}{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() { <-sem }()
		if _, err := ic.IngestStream(ctx, "tenant_a", "Events", src, ingestclient.IngestOptions{}); err != nil {
			log.Print(err)
		}
	}()
}
wg.Wait()
```

`errgroup.SetLimit` (`golang.org/x/sync`, your dependency) does the same. A full sample:
[samples/ingest-many-sources](../samples/ingest-many-sources/main.go).

- The cluster pushes back with 429 when too many ingests run at once or a client sends too many requests. Callers
  behind one address share the request budget.
- A 429 or 503 that is still there after the [retries](errors.md#retries) is returned. When the cluster sent
  `Retry-After`, the error carries it:

  ```go
  var ra interface{ RetryAfter() (time.Duration, bool) }
  if errors.As(err, &ra) {
  	if wait, ok := ra.RetryAfter(); ok {
  		// your policy: sleep, shed load or give up
  	}
  }
  ```

  `*QueryError` and `*IngestError` have `RetryAfter()`. It is the delay as given, with no ceiling; a date is the time
  from now to it. A value that is negative or unparseable, a date already past, and any other status give `false`.
- A query with `notruncation` has no result cap: use `ExecuteQueryStreaming` for it.

## Query

Three calls run KQL text against a database: `ExecuteQuery` for a query, `ExecuteMgmt` for a management command, and `ExecuteReadOnly` for either one, as a read-only request:

```go
res, err := qc.ExecuteQuery(ctx, database, "Logs | take 10", nil) // → /v2/rest/query
res, err = qc.ExecuteMgmt(ctx, database, ".show tables", nil)    // → /v1/rest/mgmt
res, err = qc.ExecuteReadOnly(ctx, database, csl, nil)           // either, read-only
```

**`ExecuteReadOnly`** is for user-authored KQL that must not change state (dashboards, Grafana):

- Text whose first line that is not blank or a `//` comment starts with `.` goes to `ExecuteMgmt`, else to
  `ExecuteQuery` (`IsManagementCommand` decides the same). The text is sent unchanged.
- Both send `request_read_only = true`, overriding a caller's `false`; other options are sent as given and the
  caller's `RequestProperties` are not modified.
- The engine refuses a state change (`*QueryError`, `request is read-only`) and more than one command (status 400).
  For a hard guarantee, also use a read-only principal.
- It blocks state changes and nothing else. A callout such as `externaldata()` still runs, so user-written KQL can make
  the cluster fetch a URL (SSRF). `ExecuteReadOnly` sends no callout option: to refuse callouts, set
  `request_adhoc_callout_disabled` (endpoints written as literals) or `request_callout_disabled` (also registered external
  tables) with `SetOption`, see the options table below. Restricting the cluster's outbound access is the hard control.

`request_read_only: true` in the properties' `Options` makes any call read-only. The names `request_readonly` and
`request_readonly_hardline` are not read-only switches: they are sent like any other option and the engine ignores them.

**Per-call settings**

Every call takes a `*ClientRequestProperties` as its last argument, as the Java and C# SDKs do, or `nil`. It holds the
`ClientRequestID`, the `Dialect` (a query only; a management command never sends it), the `Parameters` and the `Options`.
`SetOption`, `SetParameter` and `SetParameterLiteral` set one entry and return the struct, so they chain. The database
is the argument before it. The call reads the struct when it starts and never writes to it or its maps, so one value can
serve many calls as long as nothing changes it meanwhile.

`Options` is a map of option names to values, sent as `properties.Options` on `ExecuteQuery`, `ExecuteMgmt`,
`ExecuteQueryStreaming` and `ExecuteReadOnly`. The SDK sends it as given, with each name in the case you wrote and each
value with its JSON type, and checks nothing in it: the engine decides on every name and value. An unknown name, a value
of the wrong type or a datetime it cannot parse is dropped by the engine without an error; the one error is a
`servertimeout` of zero or less. The client has no default `servertimeout`; the engine's own applies when a call sets
none. `ExecuteReadOnly` sends `request_read_only: true` over any value you pass and the rest unchanged.

```go
props := (&queryclient.ClientRequestProperties{ClientRequestID: "report-7"}).
    SetOption("truncationmaxrecords", 10).
    SetOption("servertimeout", "00:01:00")
res, err := qc.ExecuteQuery(ctx, database, "range x from 1 to 100 step 1", props)
// err: the engine's "Limits exceeded" error
```

**Query parameters**

`SetParameter(name, value)` sends the value as KQL literal text in a JSON string, which the engine reads as the type the
query declares (`declare query_parameters(n:long, at:datetime)`).

```go
props := (&queryclient.ClientRequestProperties{}).
    SetParameter("n", 42).
    SetParameter("at", time.Date(2020, 12, 12, 20, 20, 20, 0, time.UTC)).
    SetParameterLiteral("tags", "dynamic(['a','b'])")
res, err := qc.ExecuteQuery(ctx, database,
    "declare query_parameters(n:long, at:datetime, tags:dynamic); print n, at, tags", props)
```

| Go value | Sent as |
|---|---|
| `string` | the text as given; text that starts as a quoted literal (`"`, `'`, a backtick, `~`, `@`, or `H` or `h` then one of those) is quoted and escaped so it arrives exactly as given |
| any integer type | the decimal digits |
| `float32`, `float64` | a decimal with a fractional part (`3.0`) from 0.001 up to but not including 10,000,000, Go's shortest form outside it; `real(nan)`, `real(+inf)`, `real(-inf)` |
| `bool` | `true` or `false` |
| `time.Time` | `datetime(...)` in UTC with seven fraction digits |
| `time.Duration` | `timespan(...)` (about 292 years at most) |
| `uuid.UUID` | `guid(...)` |
| `nil` | the parameter is left out |

Any other type (a map, a slice, a struct, a pointer) fails the call with a `*QueryError` naming the parameter, before
anything is sent. Write the literal yourself with `SetParameterLiteral`: `dynamic([...])`, a typed null such as
`long(null)`, or a duration longer than `time.Duration` holds. A management command accepts the parameters and the
engine ignores them.

What the engine reads (names are case-sensitive):

| Option | Value | Effect (engine) | Route |
|---|---|---|---|
| `servertimeout` | timespan string, e.g. `"00:05:00"` | Deadline; must be positive, capped at the server maximum, error if zero or less | query, management |
| `notruncation` | bool | Disables result truncation (true wins) | query |
| `truncationmaxrecords` | int64 | Fails with limits-exceeded above N records (lower wins) | query; not honoured in `.set-or-replace` |
| `truncationmaxsize` | int64, bytes | Fails with limits-exceeded above N bytes (lower wins) | query |
| `query_datetimescope_column` | string | Column the scope filters on | query; management embedded query |
| `query_datetimescope_from` | datetime string | Inclusive lower bound; a value the engine cannot parse is dropped | query; management embedded query |
| `query_datetimescope_to` | datetime string | Inclusive upper bound; same | query; management embedded query |
| `query_force_row_level_security` | bool | Applies row-level security even when disabled (true wins) | query |
| `query_validate_only` | bool | Parses and analyses, returns empty results (true wins) | query |
| `query_bypass_cache` | bool | Reads around the disk cache (true wins) | query |
| `request_callout_disabled` | bool | Refuses every callout (true wins, cannot be cleared) | query, management |
| `request_adhoc_callout_disabled` | bool | Refuses callouts named by a literal (true wins) | query, management |
| `request_read_only` | bool | Refuses mutating commands (true wins, cannot be cleared) | query, management |

`query_take_max_records` is registered by the engine but nothing reads it, so it has no effect. Datetime scope applies
to table reads, not to a `range()` result.

**Results**

- `PrimaryResults()`: every `PrimaryResult` table, by `TableId`, detected by `TableKind`. Metadata tables stay
  reachable with `GetTable`. `PrimaryResult()` is the first, or `nil`.
- `SingleResult()`, `SingleRow()`, `Scalar()`: the "exactly one" cases; a mismatch is a `*ResultShapeError`.
- `Table.RowsWindow(offset, limit)`: a clamped window; `Row` wrappers are built only for it.
- `Row.GetString`, `GetLong`, `GetDouble`, `GetBool`, `GetInstant` and `GetDuration` return a pointer: `nil` for a null
  cell (and for a row shorter than its column list), never `""`, `0` or `false`; `IsNull(col)` tests the same. An unknown
  column is `ErrColumnNotFound` and an unconvertible value is `ErrTypeMismatch`, both with a `nil` value.
- `Row.GetParsed(col)`: a `dynamic` value as `map[string]any`/`[]any` (nested int64 as `json.Number`); `GetObject`
  gives the JSON string. `Row.GetDuration(col)` reads a `timespan`.
- `ClientRequestProperties.Dialect` (`"Pgsql"`): a non-KQL dialect, sent as the top-level `dialect` field of a query request.

**Streaming.** `ExecuteQueryStreaming` returns a `*StreamingQueryResult`: `NextTable()`, then
`StreamingTable.NextRow()` / `NextRows(n)`; `Close()` or cancel `ctx` to stop. Rows are parsed one at a time, so memory
does not grow with rows; `Columns()` is available before the first row. A `DataSetCompletion` with errors is a
`*QueryError` from the read that reaches it: the `NextRow` that reports the end of the last table's rows (`NextRows`
returns the rows it read with it), or `NextTable()` when you skip the rows. So read each table until `NextRow` reports no
more rows: a result the engine cut at its record or size limit then fails there, after the rows that did arrive, which
stay valid. Stopping earlier, or `Close`, abandons the rest of the response unchecked. The buffered `ExecuteQuery`
returns it before any table, so a query that fails after its 200 never reads as a success. The engine sends no
progressive frames. A runnable example: [samples/streaming](../samples/streaming/main.go).

```go
sr, err := qc.ExecuteQueryStreaming(ctx, database, "BigTable | where Level == 'Error'", nil)
if err != nil {
    return err
}
defer sr.Close()
for {
    tbl, ok, err := sr.NextTable() // ok is false after the last table
    if err != nil {
        return err // a failure reported after the 200 arrives here
    }
    if !ok {
        break
    }
    for {
        row, ok, err := tbl.NextRow() // ok is false after the table's last row
        if err != nil {
            return err
        }
        if !ok {
            break
        }
        msg, _ := row.GetString("Message")
        fmt.Println(tbl.TableName(), msg)
    }
}
```

**Server errors.** A non-2xx answer is a `*QueryError` (`Code`, `Message`, `StatusCode`). A plain-text answer is the
message, length-capped; then `Code` is the status text (`BadRequest`), not an engine code. A management command that
fails after its 200 reports a `@QueryStatus` error row; `ExecuteMgmt` returns it as a `*QueryError` with status 200.
Rows of `Severity` 2 to 4 are not errors.

**Trusted endpoints.** Both client constructors refuse a host that is neither loopback nor `.edelbyte.cloud`,
`.edelbyte-dev.cloud` or `.edelbyte.dev` with `*trustedendpoints.UntrustedEndpointError`, before fetching a token.
Widen with `trustedendpoints.Default.AddTrustedHosts([]MatchRule{{Suffix: ".example.net"}}, false)` or
`SetOverride`; turn off with `WithTrustAll(true)` or `trustedendpoints.Default.SetTrustAll(true)`. Only loopback may
use `http`. `example.com` trusts its subdomains, never `evilexample.com`. `.edelbyte.io` is the website's domain, not
a cluster's, so it is not trusted.

**Headers.** Every call sends `x-client-request-id: EBGO.<op>;<uuid>` (set your own with `ClientRequestProperties.ClientRequestID`), and
`x-ms-app` and `x-ms-user`, each only when you set `ClientDetails.App` or `ClientDetails.User`, and always
`x-ms-client-version: Edelbyte.Go.Client:<sdk version>` and `User-Agent: edelbyte-go/<sdk version>`: the SDK never
reads the process name or the OS user (see `WithClientDetails`).
