# Troubleshooting

Find the call's client request id, then the symptom below. A failed send that may have changed
state is not sent again: its outcome is unknown until you check the server.

- [Enable logging](#enable-logging)
- [Is it worth sending again?](#is-it-worth-sending-again)
- [Query and management](#query-and-management)
- [Ingest logs](#ingest-logs)
- [Did my ingest land?](#did-my-ingest-land)
- [Status query and wait](#status-query-and-wait)
- [Authentication](#authentication)

## Enable logging

Each client logs through `log/slog` to its `WithLogger` logger, else `slog.Default()`, looked up per call. `Error`
shows failures, `Warn` retries; `Debug` adds request, frame, byte-count and wait lines.

```go
logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))

qc, err := queryclient.New(url, queryclient.WithLogger(logger))
ic, err := ingestclient.NewDirectIngestClient(url, ingestclient.WithLogger(logger))
tm := auth.NewDefaultTokenManager(provider, cache, auth.WithTokenManagerLogger(logger))
```

Or `slog.SetDefault(logger)` for every client; the default shows only `Info` and above. Another framework needs only a
`slog.Handler` over it: zap `zapslog.NewHandler(logger.Core())` (`go.uber.org/zap/exp/zapslog`), zerolog and logrus
`github.com/samber/slog-zerolog`, `github.com/samber/slog-logrus`.

Every message starts with `edelbyte: `; to tell clients apart, give each `logger.With("component", "ingest")`. No
level logs query text, tokens, headers, payloads or tags.

## Is it worth sending again?

Every failed query, management, streaming, ingest or status call is an `Error`. Read `Origin()`, `HTTPStatus()` and
`Permanent()`, never the message ([the rule](docs/errors.md#errors)). What the client already sent again by itself:
[Retries](docs/errors.md#retries).

```mermaid
flowchart TD
    A["a call failed"] --> B{"errors.As(err, &f)<br/>with f an Error?"}
    B -- no --> C["Your own cancellation or deadline, or your token provider's error.<br/>Not classified: fix the cause."]
    B -- yes --> D{"f.Origin()"}
    D -- client --> E["Nothing was sent: an empty or unreadable source, a tag that is not valid Unicode, a bad request id,<br/>a closed client, an untrusted host.<br/>Permanent: change the input or the client."]
    D -- transport --> F{"certificate rejected,<br/>or the client was closed?"}
    F -- yes --> G["Permanent: fix trust, or make a new client."]
    F -- no --> H["Not permanent: refused, reset, DNS, cut handshake, deadline, body cut.<br/>The outcome is unknown: check before sending a command or an ingest again."]
    D -- service --> I{"f.HTTPStatus()"}
    I -- "408, 429, 5xx but 501 and 505" --> J["Not permanent"]
    I -- "200: an error inside the answer" --> K{"did the engine give a verdict?"}
    K -- "@permanent: true, or every ingest failure Permanent" --> L["Permanent"]
    K -- "@permanent: false, code Throttled without a flag, or a Transient or unknown ingest failure" --> J
    K -- "none" --> L
    I -- "any other status" --> L
```

`Permanent() == false` means a later attempt may succeed, not that resending is safe: after a transport failure, or a 5xx on an ingest
(a 502, 503 or 504 from a proxy in front of the server can follow an ingest that committed), the request may have arrived. Look it up first ([command](#did-the-management-command-run), [ingest](#did-my-ingest-land)).

## Query and management

A retry logs `edelbyte: attempt failed, retrying` at `Warn` (`attempt`, `delay`, `origin`, `status`, 0 for no answer,
`requestId`), as in the ingest client. Otherwise only streaming logs, at `Debug`: `edelbyte: streaming query request` (`correlationID`, `database`, `queryLength`), one
line per frame, a row total per table, a parse position on a refusal. Nothing per row. `ExecuteQuery` and
`ExecuteMgmt` log no failure: the error is the signal.

Every failure of the request after it is built is a `*QueryError` with `RequestID`, the `x-client-request-id` sent (yours
with `ClientRequestProperties.ClientRequestID`). Search the server log for it.

| Symptom | Error text | Returned as | Next step |
|---|---|---|---|
| Deadline exceeded | `<op>: deadline exceeded after <d> (client deadline)` | status 0, cause `context.DeadlineExceeded`; not permanent | Defaults 270 s query, 630 s management (`WithQueryTimeout`, `WithManagementTimeout`; 0 is off). None with `WithHTTPClient` or streaming. |
| No database | `<op>: no database: every call names one` | status 0, `OriginClient`, permanent; nothing sent, no token fetched, not logged | Pass the database as the argument of the call. |
| Refused, reset, TLS failure | `<op>: transport failure` | status 0, cause the transport error; not permanent, but permanent for a rejected certificate | Check DNS, route, firewall, certificates. |
| Reset mid-response | `<op>: transport failure`, or the stream error | cause kept; not permanent | Data read so far is incomplete; rerun. |
| Non-2xx, body unreadable | `<op>: HTTP <status>, error body unreadable` | status kept, cause the read error; by status | The connection broke after the status line. |
| Server error | the server's message and `Code` | status and `Code`; not permanent for 408, 429, 5xx but 501 and 505 | 401/403: fix the credential or permission. 429/503: still there after the [retries](docs/errors.md#retries); wait longer. `RetryAfter()` is the delay the cluster asked for, when it sent one. For an ingest, look it up first ([Did my ingest land?](#did-my-ingest-land)): a 502, 503 or 504 can follow one that committed. |
| Failed in-band | the engine's message | status 200, no cause, service; permanent unless the engine says otherwise | The command ran and failed. |
| Malformed response | `<op>: transport failure`, cause the parse error | status 200, service; permanent | Report it with the request id. |
| Response cut short | `<op>: transport failure` (buffered, status 0) or the stream error (status 200) | transport; not permanent | Rerun. |
| Client closed | `<op>: client is closed` | cause `ErrClosed`; permanent | Make a new client; calls in flight at `Close` fail alike. |
| Table no longer current | `edelbyte: streaming query: table "<name>": NextTable moved past it before its rows were read to the end: ...` | wraps `ErrStaleTable`; not a `*QueryError`, so no origin or status | You read a streamed table after `NextTable` moved past it with rows unread. Read each table to its end (`NextRow` reports no more rows) before advancing, or do not keep it. |
| A streamed result stops with "Limits exceeded" | `edelbyte: streaming query completed with errors: Limits exceeded: ...` (or the engine's other completion error) | status 200, service; the engine's verdict decides | The engine cut the result at its record or size limit after sending the rows it had. The `NextRow` that reports the end of the last table's rows returns it, and `NextRows` returns the rows it read with it; those rows are valid. The message names the options that raise the limit; or narrow the query. Fewer rows and no error means the read stopped before `NextRow` reported no more rows, or after `Close`: that is not checked. |
| Token provider failed | `edelbyte: get token: ...` | the provider's error, `%w`; nothing sent | Check credentials. Token time is not in the deadline. |
| Your cancellation or deadline | the context error, `%w` | not a `*QueryError` | None. |

### Did the management command run?

After a deadline or transport failure it may have. Take `QueryError.RequestID` (or set one with `ClientRequestProperties.ClientRequestID`)
and check the server's operation log before running it again.

## Ingest logs

Lines carry `database`, `table`, `requestId` (`EBGO.ingest;<uuid>`, fresh per request, sent as
`x-client-request-id`) and `sourceId` (the source id, under which the status row is stored). Never the token,
`Authorization` or the payload.

An `*IngestError` for a sent request has `RequestID` and ends ` (request_id=...)`; a failure of one source has its
`SourceID`. Refused before sending (blank database or table, empty or unreadable source, a tag that is not valid Unicode, nil source): no
`RequestID`; all but the nil source and a blank database or table keep `SourceID`.

| Level | Message | Attributes | When |
|---|---|---|---|
| Debug | `edelbyte: ingesting` | `format`, `compression`, `rawBytes`, `payloadBytes` | About to send. |
| Debug | `edelbyte: ingest successful` | `rawBytes`, `status` | Any 2xx; 202 is stored, not committed, or with `AckBeforePublication` committed, maybe not visible yet. |
| Warn | `edelbyte: attempt failed, retrying` | `attempt`, `delay`, `origin`, `status`; no `database`, `table` or `sourceId` | A 429, about to be sent again. |
| Error | `edelbyte: ingest failed` | `status` (if the server answered), `error` (first non-blank line of the answer, at most 200 characters), `location` (a redirect, instead of `error`: no userinfo, query or fragment) | Once per failed call. |

| Symptom | `error` text | Returned as | Next step |
|---|---|---|---|
| Server rejected the data | the server's message, status 4xx/5xx | `StatusCode` the status; permanent as for a query | The message is the server's. |
| Answer before publication refused | the server's message, status 400 | `StatusCode` 400, `OriginService`, permanent | The engine refuses `AckBeforePublication` with some tracking levels; the SDK sends it as given. Change `Tracking` as the message says, or send without the option. |
| Error body unreadable | `HTTP <status>: error body unreadable` | status kept, cause the read error | Connection broke after the status line. |
| Cannot connect, reset | `ingest: transport failure` | status 0, cause the transport error; not permanent | Check DNS, route, firewall. |
| Past its deadline | `ingest to 'db'.'table' deadline exceeded (ingest deadline <timeout>)` | status 0, cause `context.DeadlineExceeded` | Default 120 s, `WithIngestTimeout`; covers the upload. |
| The service refused the tag | the server's message, status 400 | service, `StatusCode` 400, permanent; one request was sent | The engine checks a tag's length (today at most 256 characters); the SDK checks none, and the limit applies to the ingest call only (a status query or wait sends the tag and the service decides). Send a shorter tag; the message does not repeat it. |
| A tag that is not valid Unicode | `Ingest rejected: tag must be text that is valid Unicode` | status 0, client, permanent, `SourceID` set on the ingest call, nothing sent | The tag has bytes that are not valid UTF-8, which cannot be sent unchanged and are never replaced. Pass valid Unicode text. The tag is not shown in the message or the logs. A status query or wait by tag refuses it the same way, with no `SourceID`. |
| Source unopenable or unreadable | `Ingest rejected: cannot open the source: ...` / `... cannot read the source: ...` | status 0, client, permanent, cause kept | Fix the file or stream. |
| Body over the server's limit | the server's message | `StatusCode` 413, service, permanent | The server answers 413; send smaller payloads. |
| Token provider failed | not logged | the provider's error, `%w`; nothing sent | Check credentials. |

Not logged: your cancellation (the context error, `%w`), a call on or cut by `Close` (`ErrClosed`), a token provider
failure, and a rejected input (`Ingest rejected: ...`, status 0, client): a blank database or table, an empty payload, a tag that
is not valid Unicode, a nil source.

### The ingest succeeded but the rows are garbage, or the engine cannot parse them

The data was compressed and not declared, so it was gzipped twice. In `edelbyte: ingesting`, `compression` is `gzip`
and `payloadBytes` is about `rawBytes` or more. Declare it: `source.SourceOptions{Compression: source.CompressionGZip}`;
a `.gz` file is declared by its extension. See
[Compression](docs/ingest.md#compression).

## Did my ingest land?

After a deadline, reset or crash it may have; resending one that landed ingests twice. Look it up first. What an empty
lookup means depends on the `Tracking` level the ingest was sent with ([the levels](docs/ingest.md#tracking-an-ingest)):

- `TrackingFull`: every outcome gets a row, an inline success (200) and a failure within seconds, a queued (202) ingest
  once it settles (seconds to hours). A row settles the question. No row yet can still be a queued ingest, so wait that
  long before taking the request for lost and sending it again.
- `TrackingFailuresAndQueued`: a failure and a queued (202) success get a row. No row says the ingest either succeeded
  inline (200), is queued and not settled yet, or never arrived: it does not settle the question.
- `TrackingFailuresOnly` (the default): only a failure gets a row. No row says nothing. It can be a success, a request that
  never arrived, or one the server never read, and waiting does not change that. Sending again may ingest the data twice.

So a lookup can settle a doubtful success only if the ingest asked for `TrackingFull` before it was sent (a failure has a
row at every level). For small or frequent ingests, where `TrackingFull` is too expensive, put a key in the data that lets
you drop a duplicate when you query it. Where to look:

- **Source id** (`IngestError.SourceID`, or yours): `ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: database, Table: table, IDs: []uuid.UUID{id}}, 0)`.
  `IngestionStateInProgress` is a queued ingest that has not settled: look again later. `IngestionStateNotFound` is not a
  verdict that it is lost, and what it says follows the levels above.
- **Tag**, every request of a job: `ic.QueryIngestionStatus(ctx, ingestclient.IngestionStatusFilter{Database: database, Table: table, Tag: tag}, 0)`.
- **A 501 `NotImplemented`** on a status query or a wait: the table also receives queued ingests from another flow, and
  the engine cannot list its in-progress rows. The request is not lost; the query cannot be answered for that table.
- **Request id** from a log line, through the query client:
  `.show ingestion status | where RequestId == "EBGO.ingest;<uuid>"`.

## Status query and wait

A query or a poll sends `.show ingestion status | where ...` to `/v1/rest/mgmt` with its own request id, `EBGO.mgmt;<uuid>`.

| Level | Message | Attributes | When |
|---|---|---|---|
| Debug | `edelbyte: looking up the ingestion status` | `database`, `requestId` | Each command, one per 100 values. |
| Debug | `edelbyte: ingestion status answered` | `rows`, `requestId` | Each answer. |
| Debug | `edelbyte: ingestion status row with an unknown status` / `... source kind` | `sourceId`, `status` / `sourceKind` (the engine's text) | Each row this SDK does not know the state or source kind of. Never the tag. |
| Debug | `edelbyte: ingestion status row failed without readable failure details` | `sourceId` | A failed row whose `FailureDetails` is not a JSON object: its entry has no error code or text. |
| Debug | `edelbyte: ingestion status wait started` / `... ended` | `filters`, `values`, `tag` and `startedOn` (`given` or `none`; the tag itself is never logged), the five settings / `polls`, `found`, `pending`, `timedOut` | Once per wait. The first poll comes after `fastInterval` (10 s by default). |
| Debug | `edelbyte: ingestion status tag counted` | `queued`, `active`, `reading` | Each poll of a tag alone: its count, and whether the rows are read in the same poll. Never the tag. |
| Debug | `edelbyte: ingestion status poll` | `poll`, `at`, `answeredAt`, `requestId`, `found`, `pending`, `next` | Each poll; one cut by the timeout has its own line. |
| Debug | `edelbyte: ingestion status seen` | `sourceId`, `poll`, `status`, `rowRequestId`, `startedOn`, `duration`, `endedOn` (engine times, UTC) | Each value found. |
| Warn | `edelbyte: attempt failed, retrying` | `attempt`, `delay`, `origin`, `status`, `requestId` | A command about to be sent again. |
| Error | `edelbyte: ingest status lookup failed` | `database`, `requestId`, `status` (if answered), `error` | Once per failed query or poll: a non-2xx answer, an error inside a 200, a row that cannot be read (`error` names the row and the column), a transport failure and a deadline. |

| Symptom | Returned as | Next step |
|---|---|---|
| Non-2xx answer | `*IngestError`, status set, the lookup's `RequestID`, no `SourceID` | The message is the server's. |
| Failed in-band (`@QueryStatus`) | `*IngestError`, status 200 | The text is the engine's. |
| Past its deadline | status 0, `Ingest status lookup failed: deadline exceeded (lookup deadline <ms> ms)` | A longer `lookupTimeout` or `IngestionWaitOptions.LookupTimeout`. |
| Unreadable row | status 200, `... status row <n>: column '<name>': ...` | Report it with the request id. |
| The wait refuses a result | status 0, client, `Ingest status wait needs tracking failuresAndQueued or full: ...` | A result sent with `TrackingFailuresOnly` never gets a success row. Send with `TrackingFailuresAndQueued` or `TrackingFull`. A result sent with `AckBeforePublication` has no status to wait for: query the table. If the records do not appear, `QueryIngestionStatus` by its source id shows a failure of data the server stored instead. |
| The wait timed out | no error: `IngestionWaitResult.TimedOut()` | Look the pending values up later; do not resend. A tag alone covers queued requests only: with none queued it returns empty on its first count, not timed out; timed out with no statuses means the count or the read of the rows was cut by the timeout. |
| A wait by tag returned empty | no error: no statuses, `TimedOut()` false | Nothing was queued under the tag: a 200 request is no part of it, and under `TrackingFailuresAndQueued` it leaves no row. A call answered before publication (`AckBeforePublication`) leaves none either: query the table; one the server stored instead leaves a row while it waits and if it fails. Wait on `StatusFiltersOf(results)`, or query by tag under `TrackingFull`. Check the tag, the table, the database, and that a `StartedOn` you passed is not later than the requests. |
| A retry shows the old `Failed`, or is not seen | no error | A retry under the same source id: the engine hides the retry's in-progress row while an earlier attempt has an outcome, and a failed queued request stays the newest row when its retry is answered 200. Give each attempt its own source id, or wait on the retry's own result (`StatusFilterOf(result)`), which ends only on a row of its own request. |
| A wait by tag stays open to the timeout | `Pending` lists requests you did not send | A request of an earlier run, still in progress under the same tag, is counted. Use a fresh tag per run, or pass a `StartedOn`. |

## Authentication

`DefaultTokenManager` and the caching first-party providers log at `Debug` to `auth.WithTokenManagerLogger` (OrgService
configs: `Logger`), else `slog.Default()`. Never the token. `UserTokenProvider` and `StaticTokenProvider` log nothing.

| Level | Message | When |
|---|---|---|
| Debug | `auth: cache hit` | A cached token was returned. |
| Debug | `auth: refresh start` | A fetch starts, blocking or in the background. |
| Debug | `auth: refresh complete` | The fetch succeeded. |
| Warn | `auth: background refresh failed` | The cached token is still returned. |

| Symptom | Cause | Next step |
|---|---|---|
| A 401 on the first request, token looks valid | Wrong `ExpiresAt`, or clock skew | Read the expiry from the token response. The SDK treats a token as expired 2 minutes early. A vendor library that manages expiry can return `ExpiresAt: nil`. |
| 401 on every request | Stale cached token, wrong audience, or the header stripped | The clients drop the cached token on a 401; a caching provider of your own implements `auth.TokenManager`. Entra `AADSTS500011`: the scope was built from the cluster URL; use [discovery](docs/authentication.md#discovery-rfc-9728). Middleware in a `WithHTTPClient` client may strip `Authorization`. |
| `provider unavailable: <cause>` | `UserTokenProvider` wraps the callback's error (`*auth.ProviderUnavailableError`) | `errors.As` gives `.Cause`. Often an IdP timeout, a wrong secret, an expired certificate. |
| `token refresh failed: <cause>` | `DefaultTokenManager`: `GetToken` failed on a cache miss | `errors.As` with `*auth.TokenRefreshError`. |

To see every call into a provider of your own, wrap it:

```go
type loggingProvider struct {
    inner  auth.TokenProvider
    logger *slog.Logger
}

func (p *loggingProvider) GetToken(ctx context.Context, req auth.TokenRequest) (auth.AccessToken, error) {
    p.logger.Debug("GetToken called", "audience", req.Audience, "tenant", req.Tenant)
    tok, err := p.inner.GetToken(ctx, req)
    if err != nil {
        p.logger.Error("GetToken failed", "err", err)
        return auth.AccessToken{}, err
    }
    p.logger.Debug("GetToken succeeded", "hasExpiry", tok.ExpiresAt != nil, "expired", tok.IsExpired(time.Now()))
    return tok, nil
}

func (p *loggingProvider) CacheKeyFor(req auth.TokenRequest) auth.CacheKey { return p.inner.CacheKeyFor(req) }
func (p *loggingProvider) Close() error                                     { return p.inner.Close() }
```
