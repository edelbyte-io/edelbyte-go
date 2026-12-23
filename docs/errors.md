# Errors

Every failed call returns an `Error` (`queryclient.Error` and `ingestclient.Error` are the same type). `*QueryError`,
`*IngestError`, `*IngestCommandError`, `*IngestCommandParseError` and `*trustedendpoints.UntrustedEndpointError`
implement it.

```go
var f queryclient.Error
if errors.As(err, &f) && !f.Permanent() {
    // Failed after the client's own retries, or not one it sends again (a reset on an ingest).
}
```

| Method | Meaning |
|---|---|
| `Permanent()` | `true`: the same request on the same client cannot succeed without a change by you or an operator |
| `HTTPStatus()` (`StatusCode`) | Status of the answer that carried the failure; `200` for an error inside a 200 answer, `0` when none arrived or nothing was sent |
| `ErrorCode()` | The engine's error code, else `""`. `QueryError.Code` is the status text of a non-2xx answer, the code sent with the message for an error inside the 200 of a buffered query, else `""`: read `ErrorCode()` |
| `Origin()` | `OriginService`: an answer carried it (has a status). `OriginTransport`: connection, deadline or close during the call. `OriginClient`: nothing was sent |
| `ClientRequestID()` | The request id, also ending the message as ` (request_id=...)`; `""` if nothing was sent |
| `RetryAfter()` | `*QueryError` and `*IngestError` only: the delay a 429 or 503 asked for in `Retry-After`, and whether it did; a retry waits at least this long |

`Permanent()` is the engine's verdict when it sent one, else:

| Failure | `Permanent()` |
|---|---|
| Refused or reset connection, DNS, a cut TLS handshake, the call's deadline | `false` |
| A rejected server certificate | `true` |
| The client closed during the call | `true` |
| HTTP 408, 429, 5xx except 501 and 505 | `false` |
| HTTP 501, 505, other 4xx (401, 403 included), 3xx | `true` |
| An unreadable 2xx body, a malformed stream | `true` |
| An error inside a 200 answer | its `@permanent` flag when it has one; else `true`, except code `Throttled` (`false`) |
| `.ingest into table` with no tablet | `true` only if every `FailureKind` is `Permanent` |
| Refused before sending (bad source, a tag that is not valid Unicode, request id or tracking level, closed client, a wait on a `TrackingFailuresOnly` result, untrusted endpoint) | `true` |

The rule reads the status and the cause's type, never the message. Token provider failures and your own cancellation
are not an `Error`. As a flow: [Is it worth sending again?](../TROUBLESHOOTING.md#is-it-worth-sending-again)

## Retries

The client sends a failed call again by itself, with the same request id and, for an ingest, the same source id and
bytes. The status alone decides; `Retry-After` only sets the wait.

| Failure | A read | A call that may change state |
|---|---|---|
| 429 | sent again | sent again |
| 408, 5xx except 501 and 505, no answer (refused, reset, DNS, deadline) | sent again | returned: it may have run |
| An error inside a 200 answer of a query, not permanent | sent again | |
| An error inside a 200 answer of a management command | returned | returned |
| Anything permanent, a token provider failure, your cancellation, a stream that fails while read | returned | returned |

- **A read** is `ExecuteQuery`, `ExecuteReadOnly`, the send of `ExecuteQueryStreaming`, a status query and each command
  of a wait's poll. **A call that may change state** is an ingest and `ExecuteMgmt`, whatever the command.
- **An ingest can be stored twice**: with the cluster's ingest queueing, a 429 can answer an ingest whose data may already
  be queued. Where that matters, use `NoRetry()` and [look it up](../TROUBLESHOOTING.md#did-my-ingest-land) first. It
  also stops the retries of that client's status queries and waits: use a second client for those.
- **Your own retry loop** multiplies with the client's: up to 4 requests per round. Use `NoRetry()` with it.
- **The default** is `ExponentialBackoff(4, time.Second, 30*time.Second)`: up to 3 retries after 1 s, 2 s and 4 s, each
  shortened at random by up to a half. A longer `Retry-After` is waited in full.
- **The call's deadline** bounds the attempts and the waits together. A wait that does not fit ends the call with the last
  failure. A streaming query and a `WithHTTPClient` client have no deadline from the SDK: only the attempts and your `ctx` bound them.
  The `Timeout` of a supplied client bounds each attempt, so a call can take that long per attempt, plus the waits.
- `Close` during a wait ends the call with the last failure. Each retry logs one `Warn` line.

```go
qc, err := queryclient.New(clusterURL,
	queryclient.WithRetryPolicy(queryclient.ExponentialBackoff(6, time.Second, 30*time.Second)))

// One attempt per call.
ic, err := ingestclient.NewDirectIngestClient(clusterURL, ingestclient.WithRetryPolicy(ingestclient.NoRetry()))
```
