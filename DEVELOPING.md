# Developing the Go SDK

For users: [README.md](README.md).

## Build and test

Run from the repository root:

```bash
make build     # go build, the SDK module and the nested modules
make test      # unit and conformance tests, race detector (skips e2e; cached; needs cgo)
make fmt       # gofmt -w
make lint      # golangci-lint (.golangci.yml), the SDK module and the nested modules
make ci        # what CI runs: gofmt check, lint, build, test, vet of the nested modules
make modules   # every go.mod is the SDK module's or a listed nested one
make bench     # streaming benchmarks (query client)
make e2e       # integration tests against a cluster, -count=1
```

One package: `go test -race ./ingestclient/`. The Makefile needs a POSIX shell and `find`, and the race detector
needs cgo (a C compiler); on Windows, use WSL or run `go test ./...` directly.

- `make test` skips the e2e tests, which are modules of their own: Go's test cache ignores environment variables, so
  a cached e2e result would be stale.
- e2e needs `EDELBYTE_CLUSTER_URL`; `EDELBYTE_TOKEN` is optional, `EDELBYTE_DATABASE` defaults to `e2e`. The ingest
  auth e2e starts a Keycloak container (Docker).
- CI (`.github/workflows/ci.yml`) adds `go mod tidy -diff` and govulncheck on the latest patch of the `go.mod` line. A
  release also passes `sh .github/release-checks.sh <dir>`: version and tag, the module zip and its content, a consumer
  build by version.

## Layout

One module, `go.edelbyte.io/sdk`, `go.mod` at the repository root, one tag per release.

```text
go.mod        go.edelbyte.io/sdk: third-party requires only, no replace
api/          failure/ (Error, the classification rule), trustedendpoints/, clientdetails/; no package of its own
auth/         TokenProvider, DefaultTokenManager, providers, RFC 9728 discovery
queryclient/  V2QueryClient, results, streaming, read-only routing
ingestclient/ ingest_client.go, status.go (the query, rows), wait.go
ingest/       source/: sources, formats, compressions
internal/     wire/ (hand-written HTTP client, wire types), transport/ (+ transporttest/), lifecycle/ (close state,
              ErrClosed), doccheck/ (type-checks the docs' Go snippets), apicheck/ (the public API record); not
              importable from outside
*/e2e/        nested modules: auth/e2e/, query/e2e/, ingest/e2e/ (which keeps testcontainers-go out of the SDK's
              requirements)
samples/      nested modules: quickstart/, ingest-many-sources/, streaming/
conformance/  the shared conformance suite (fixtures, manifest.json); a module of its own that requires nothing
.github/      modzip/ (nested module, builds the zip; Go 1.26 for golang.org/x/mod), release-checks.sh, workflows
```

A nested module is left out of the SDK module and its zip. It requires `go.edelbyte.io/sdk` at the release version
(bumped with each release) and builds against this tree with `replace go.edelbyte.io/sdk => ../..`, which
consumers ignore. It may import `internal/`: Go checks the import path, and its path is under `go.edelbyte.io/sdk/`.
`conformance/go.mod` only keeps the test data out of the zip; the tests find the suite by walking up to
`conformance/manifest.json`.

Layers, enforced on code and tests by `depguard` in `.golangci.yml` (`make lint`). An arrow is "may import":

```text
queryclient ─┬─ ingestclient   the two clients never import each other (ingest/e2e may import queryclient)
             │
             ├──► auth          imports no SDK package
             ├──► api ──────┐   imports only internal
             └──► internal ◄┘   imports only api and internal
```

Code that `query` and `ingest` share goes in `internal/`, not in an exported package. `internal/wire` is the wire
model; the few of its types a public signature needs (`RequestProperties`, `ResultTable`, `ResultColumn`, `TableKind`)
have public copies in `queryclient`, converted at the boundary (`queryclient/types.go`). No exported signature may
name an `internal/` type: it compiles, but a caller cannot name the type.

## Transport

`internal/transport` gives both clients their `*http.Transport`: `Query()` (HTTP/2 over TLS with PING, HTTP/1.1
fallback) and `Ingest()` (HTTP/1.1). Every number (PING interval and timeout, idle and connect timeouts) is a constant
at the top of `transport.go`. A `WithHTTPClient` client is used untouched.

- No redirect is followed; the transport replays no request after a connection failure; retries are
  [`internal/retrier`](#retries).
- Each client owns its pool. Never fall back to `http.DefaultTransport`.
- `transporttest` holds the keep-alive test helpers. Conformance tests find `conformance/manifest.json` by walking up
  from the package directory.

## Ingest request body

`Content-Length` on every request means `IngestStream` builds the whole multipart body in memory, in a `chunkBuffer`
(`ingestclient/body_buffer.go`). The server refuses a chunked upload (411), so the length must be known before the
request starts. It is `Len()`.

```mermaid
flowchart LR
    src["src.Data()"] --> ctx["ctxReader<br/>stops on cancel"]
    ctx --> comp["gzip writer, level 1<br/>from a pool; only when the client gzips"]
    comp --> buf["chunkBuffer<br/>chunks of 32 KiB up to 256 KiB"]
    buf -->|"Reader(): io.MultiReader"| req["http.Request<br/>ContentLength = Len()<br/>GetBody = Reader()"]
    req --> sock["socket"]
```

The chunkBuffer is a list of byte slices, written in order and never copied or merged:

```text
Write(p) ──►  chunks:  [32K][64K][128K][256K][256K][256K][256K]
                         full full  full  full  full  full  filling
                                                             ▲
                                                       always writes here
```

- **Writing:** `Write` fills the last chunk. When it is full, it appends a chunk twice the size of the previous one, up
  to `maxChunkBytes` (256 KiB). Written bytes never move.
- **The cap:** the last chunk is rarely full, and its unused tail is memory beyond the body. A 4 MiB cap left up to
  4 MiB; 256 KiB leaves at most 256 KiB, about 0.6 to 2 % of a typical body. Any cap from 64 to 512 KiB measured the
  same in time; 1 MiB allocated 4.57 MB for a 3.35 MB body, over the 1.2× the benchmark allows.
- **Reading:** `Reader()` is an `io.MultiReader` over one `bytes.Reader` per chunk, so the chunks read back as one
  stream. Each call starts at the beginning, which is what lets net/http resend the body.
- **Not pooled:** the gzip writer is pooled (`gzipWriters`, returned by `Close`), the chunks are not. net/http reads a
  request body after `Do` returns (an early 401 or 413) and again on a retry (`Reader()`, or net/http's own through `GetBody`), so a chunk could only be
  recycled once the last reader is closed and `Do` has returned.

Rejected alternatives:

- **`bytes.Buffer`**: grows by doubling and copying; a 95 MiB body peaked near 280 MiB.
  `TestIngestStream_BodyAllocatesAboutThePayload` pins it.
- **`bytes.Buffer.Grow`**: the final size is unknown (gzip, streams); growing to a guessed size wastes memory.
- **`io.Pipe`**: no size up front, so the request goes chunked.
- **`net.Buffers` in `Reader()`**: its `Read` consumes the list, so the `GetBody` resend would send an empty body under
  the old `Content-Length`. `TestChunkBufferRoundTrip` reads the buffer twice for that reason.

`ContentLength` is set by hand from `Len()`: net/http infers it only for its own buffer types.

## Ingest tracking

```mermaid
sequenceDiagram
    participant C as caller
    participant I as DirectIngestClient
    participant G as /v1/rest/ingest
    participant M as /v1/rest/mgmt
    C->>I: IngestStream(src, IngestOptions)
    I->>G: properties {id = source id, tag, tracking, ackBeforePublication}, x-client-request-id EBGO.ingest;<uuid>
    G-->>I: 200 completed / 202 queued
    I-->>C: IngestionResult
    C->>I: WaitForIngestionStatus(StatusFiltersOf(results))
    loop at 10 s, every 10 s to 30 s, every 20 s, last at the timeout
        I->>M: .show ingestion status | where ... Namespace ... | where Id == guid(...) and Tag and StartedOn, read-only, EBGO.mgmt;<uuid>
        M-->>I: rows, matched by Id and the result's RequestId
    end
    I-->>C: IngestionWaitResult
    C->>I: QueryIngestionStatus(IngestionStatusFilter)
    I->>M: the same scope, then the id term, Tag == "..." and StartedOn >= datetime(...), one command per 100 ids
    M-->>I: rows
    I-->>C: one IngestionStatusEntry per id
```

- The query and the poll go through `wire.Client.Management` on the ingest client's own transport and token; `ingest`
  does not import `query`.
- Every time of the wait is a constant at the top of `wait.go` and `status.go` (`defaultLookupTimeout`).
- **One scope for every command**: `scope.stage()` splits a qualified table name at the last `::` and always pins
  `Namespace` (`''` at the root); the query and the wait both go through `sendLookup`, and the count command of a tag
  alone through `sendCount`, both on `exchange`. `predicate(ids, terms)` builds every predicate: `Id == guid(x)` for
  one id, `Id in (…)` for more, then `terms(tag, startedOn)` (`wire.KQLDateTime` for the time). `checkFilter`
  refuses a blank name, an empty segment, the empty id and neither ids nor tag before a
  token or a request (the tag is checked only for valid UTF-8, `badTagText`: the engine decides the length and the characters), for the query and every filter of a wait; `scope.check()` stays the
  ingest call's too, so it does not do that.
- **Rows are decoded, not read cell by cell**: `readStatusRow` puts the cells under their column names in one JSON
  object and `json.Unmarshal`s it into `statusRowWire`; `toRow` converts the strings (`parseGUID`, `parseDatetime`,
  `parseTimespan`) and `column(name, parse, s)` names the column in a failure. The status tables are system tables with
  a fixed schema, so the only shape check is the four required columns (`Id`, `RequestId`, `Status`, `StartedOn`).
- **One entry per id**: `orderedRows` sorts newest first, a terminal row first at one time, then keeps an attempt
  delivered twice once; `collapse` takes the first row of each id. The sort is what lets a settled row beat an
  in-progress one reported at the same moment, in the query and the wait alike.
- **The tag** in a command is `quoteTag`: the five escapes of the contract (`\`, `"`, newline, CR, TAB), not
  `json.Marshal`, which would also escape `<`, `>`, `&` and U+2028 and send other bytes than the other SDKs.
- The wait tests run in a `testing/synctest` bubble with an in-memory transport: the `wait_script.json` cases run on
  virtual time.

## Errors

Every failed call is a `failure.Error` (`api/failure`, re-exported by both clients). A raise site fills in what it
knows; `Permanent()` decides the rest, so no site decides permanence:

```mermaid
flowchart LR
    S["raise site<br/>callError, wrapStreamError, inBandV2Error,<br/>errorFromResponse, sendError, lookupFailed, ..."] -->|"StatusCode, Cause, RequestID<br/>origin if it knows it<br/>verdict and errorCode if the engine sent them"| E["*QueryError, *IngestError,<br/>*IngestCommandError, ..."]
    E --> P["Permanent()"]
    P -->|"verdict set"| V["the engine's word"]
    P -->|"no verdict"| R["failure.Permanent(origin, status, cause)"]
    R --> O{"origin"}
    O -->|client| T1["true"]
    O -->|transport| T2["rejected certificate or ErrClosed in the cause chain: true, else false"]
    O -->|service| T3["status table: 408, 429, 5xx but 501 and 505 false, else true"]
```

- **Origin** defaults from the status: one means service, none transport (`failure.OriginOf`). `IngestError.local`
  marks the SDK's own refusal (client). A stream cut after its 200 sets transport with status 200.
- **Status** is `0` for no answer, `200` for an error inside a 200. `Error()` prints `status=` only for other statuses
  (`failure.ShowStatus`).
- **Never classify by message.** The cause's type decides: `*tls.CertificateVerificationError` and `x509` errors,
  `lifecycle.ErrClosed`, `*json.SyntaxError`.
- **A new raise site** sets a status or origin where the default is wrong and adds an `ERR-*` case. Find the sites:
  `grep -n 'QueryError{\|IngestError{'` in `queryclient` and `ingestclient`.
- **Tests**: `conformance_errors_test.go` in both clients plays ERR-1 to ERR-10 against scripted servers and checks
  the invariants (service has a status; client has neither status nor request id). `api/failure/failure_test.go`
  checks `manifest.errors.policy`; `query/e2e/error_classification_e2e_test.go` probes a cluster.

## Retries

`internal/retrier.Do` is the one loop, and its `shouldRetry` the one place that names a retried status. `api/retry.Policy`
gives only the attempts and the delays.

| Call | Kind | What `Do` wraps |
|---|---|---|
| `executeQuery` | read | send and in-band check |
| `ExecuteQueryStreaming` | read | send |
| `executeMgmt` | read from `ExecuteReadOnly`, else state-changing | send |
| `exchange` (status query, wait) | read | one command |
| `ingest` | state-changing | `post`: the `chunkBuffer` is built once and read again per attempt |

- The `ctx` given to `Do` carries the caller's cancellation, `Close` and the call's deadline. A poll's deadline is
  its `LookupTimeout`, and the wait's timeout cancels it: a retry wait past the deadline fails the poll, one past the
  wait's end is a timed-out wait.
- **Tests**: `conformance_retry_test.go` in both clients plays RETRY-1 to RETRY-22 through `transporttest.RetryCase` on
  `testing/synctest` time, with `Retrier.Jitter` fixed. A test that counts requests of a failing call sets `NoRetry()`.

## Logging

`log/slog`: `WithLogger` (`auth.WithTokenManagerLogger` for the token manager), else `slog.Default()`, looked up per
call. `DEBUG` for frames, byte counts, flushes and the wait; one `ERROR` per failed ingest, status query or poll. The
query client logs above `DEBUG` only the retries' `WARN`. Per row only the `DEBUG` lines of `logRows` (an unknown status or source kind,
unreadable failure details); never a token, header, body or tag.

Log the critical areas, so a failure can be diagnosed from the log alone:

- **A failure is logged once**, when the call gives up (`logLookup` for the status query and the wait, the ingest's own
  line for an ingest), at `ERROR`, with the request id, the database and the engine's text cut to one line
  (`logText`). A parse failure is a failure: an unreadable row is logged by `lookupFailed` with `status row N: column
  'X': ...`, not swallowed. Callers do not log it again.
- **A value the SDK does not understand but tolerates** is logged at `DEBUG` with the engine's text and the source id: an
  unknown status or source kind, a failed row whose `FailureDetails` is not an object (`logRows`). Never the tag.
- **Not logged on purpose**: your own cancellation, a call cut by `Close`, a token provider failure and a refused input
  (`Ingest rejected: ...`): the error is the signal.
- A new parse or decode step that can fail or drop data silently needs one of the first two. No test pins log output;
  the lines are listed in [TROUBLESHOOTING.md](TROUBLESHOOTING.md).

## Tests

- Each fix pins a test that fails without it.
- Tests run in-process against `httptest` servers and raw listeners; only `make e2e` needs a cluster.
- `conformance_*_test.go` reads `conformance/`; a scenario runs or is skipped.
- `internal/doccheck` type-checks every Go block of the README, TROUBLESHOOTING.md and samples/README.md against this tree,
  so a renamed API fails `make test`. A snippet may leave `ctx`, `clusterURL`, `qc` and the like undeclared (the test
  declares them); a snippet that needs a module the SDK does not require is skipped (`thirdParty` in the test).
- `internal/apicheck` compares the exported API of every public package with `internal/apicheck/testdata/sdk.api`, one
  line per name, field and method, without parameter names. Any change fails `make test`; after an intended one, run
  `go test ./internal/apicheck -update` and commit the file with it, so the API change shows in the review.
