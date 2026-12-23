# Transport and logging

What a client does with its connections and how to log it: closing clients, connection behaviour, and logging.

## Closing clients

`Close()` refuses new calls, cancels those in flight and releases the idle connections of a transport the SDK built.
Such calls fail with an error wrapping `ErrClosed` (`errors.Is(err, queryclient.ErrClosed)`, or `ingestclient`), and
open no connection; a streaming read too. `Close` is idempotent and goroutine-safe. A `WithHTTPClient` client and a
token provider you pass are yours to close. Go has no reliable finalizer: call `Close`.

## Connection behaviour

| Client | `https://` | `http://` | Keep-alive |
|---|---|---|---|
| Query | HTTP/2 (ALPN), HTTP/1.1 fallback | HTTP/1.1 | HTTP/2 PING every 10 s |
| Ingest | HTTP/1.1 only | HTTP/1.1 | none |

The PING keeps a silent long query alive on a network path that drops idle connections.

- Connect and TLS handshake: 10 s each, DNS counted in the connect. No read or write timeout.
- Deadlines, whole request: query 270 s (`WithQueryTimeout`), management 630 s (`WithManagementTimeout`), ingest 120 s
  (`WithIngestTimeout`); streaming none; 0 turns one off. [Retries](errors.md#retries) and their waits are included.
- The first token is fetched before the deadline starts, so a slow identity provider on a cache miss is not counted in any
  of them; a retry fetches its own, inside the deadline. Your `ctx`, or `Close`, ends the fetch of a built-in provider (a `UserTokenProvider` callback gets the same `ctx`); with neither, it takes as long as the provider does.
- A transport failure is a `*QueryError` / `*IngestError` with status 0, `Cause` and `RequestID`. The outcome of a sent
  command is then unknown: check before running it again. The SDK sends only a read again
  after one ([Retries](errors.md#retries)).
- Redirects are never followed, so a 3xx cannot carry the token elsewhere.
- Idle connections close after 300 s, before the cluster closes them. Each client has its own pool: reuse one per cluster.
- A `WithHTTPClient` client is used as is: no PING, redirect policy or deadline from the SDK.
- A silent query cut after the same idle time every run: a hop on the path closes idle connections and sees no PING,
  because PING is off (no `https://`, or your own client) or a proxy on the path does not pass it on.

## Logging

`log/slog`: `WithLogger` per client (`auth.WithTokenManagerLogger` for the token manager), else `slog.Default()`.
Streaming, ingest, the status query, the wait and token caching log at `Debug`; a failed ingest, status query or poll
logs one `Error`, with the request id and the engine's text: a row the SDK cannot read, a failed command and a deadline
included. Each [retry](errors.md#retries) logs one `Warn`; `ExecuteQuery` and
`ExecuteMgmt` log nothing else. No token, header, body or tag is logged. Every line:
[TROUBLESHOOTING.md](../TROUBLESHOOTING.md).
