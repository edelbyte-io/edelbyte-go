# Edelbyte Go SDK

Go SDK for Edelbyte: KQL queries and management commands, streaming results, stream and file ingest with ingestion
status, and token providers for OIDC, AWS IAM, Azure managed identity and OrgService service accounts. One module, `go.edelbyte.io/sdk`; a program links only the packages it imports.

| Package | Import path | For |
|---|---|---|
| query client | `go.edelbyte.io/sdk/queryclient` | KQL queries, management commands, streaming, read-only execution ([Query](docs/query.md#query)) |
| ingest client | `go.edelbyte.io/sdk/ingestclient`, `.../ingest/source` | Stream and file ingest, status query and wait ([Ingest](docs/ingest.md#ingest)) |
| `auth` | `go.edelbyte.io/sdk/auth` | Token providers: OIDC (Entra, Keycloak), AWS IAM, Azure MSI, OrgService service accounts; RFC 9728 discovery ([Authentication](docs/authentication.md#authentication)) |
| `failure`, `clientdetails`, `trustedendpoints` | `go.edelbyte.io/sdk/api/...` | Shared by both clients: the failure classification ([Errors](docs/errors.md#errors)), the app and user details, the trusted cluster hosts |

## Install

Add the SDK to your module with `go get`:

```bash
go get go.edelbyte.io/sdk
```

Go 1.26 or newer.

## Quick start

The example creates a query client with a token, runs a query and maps the rows to strings. It then creates a direct ingest client and ingests a stream and a file:

```go
import (
    "go.edelbyte.io/sdk/queryclient"
    "go.edelbyte.io/sdk/ingestclient"
    "go.edelbyte.io/sdk/ingest/source"
)

qc, err := queryclient.New(clusterURL,
    queryclient.WithToken(token),
)
if err != nil {
    return err // nil client: nothing to close
}
defer qc.Close()

res, err := qc.ExecuteQuery(ctx, database, "MyTable | limit 10", nil)
if err != nil {
    return err
}
names := queryclient.MapRows(res.PrimaryResult(), func(r queryclient.Row) string {
    name, _ := r.GetString("name") // *string: nil for a null cell
    if name == nil {
        return ""
    }
    return *name
})

ic, err := ingestclient.NewDirectIngestClient(clusterURL,
    ingestclient.WithToken(token),
)
if err != nil {
    return err
}
defer ic.Close()

ir, err := ic.IngestStream(ctx, database, "MyTable",
    source.NewStreamSource(reader, source.IngestionFormatJSON, source.SourceOptions{}), ingestclient.IngestOptions{})
// ir.SubmissionStatus: completed (200, committed) or queued (202, see docs/ingest.md)

// A file: compression from the extension (.gz), a random source id.
ir, err = ic.IngestFile(ctx, database, "MyTable", "events.csv.gz", source.IngestionFormatCSV,
    ingestclient.IngestOptions{IgnoreFirstRecord: true})
```

`Row` accessors return an error for a missing column, not a zero value. Runnable version: [samples/](samples/README.md).

`WithToken(token)` sends a token you already hold. For a credential the SDK should use to get and refresh tokens, pass
a provider to `WithTokenProvider` instead (the ingest client takes the same option):

```go
// Microsoft Entra, app id and key (a client secret). The scope is the cluster's, discovered, never its hostname.
meta, err := auth.DiscoverProtectedResource(ctx, clusterURL, nil)
scope, err := meta.EntraScope()
p, err := auth.NewOIDCTokenProvider("https://login.microsoftonline.com/"+tenantID+"/v2.0",
    clientID, clientSecret, []string{scope}, nil)

// AWS: an assumed IAM role's temporary credentials (the session token is required).
// p, err := auth.NewAwsIamTokenProvider(accessKeyID, secretAccessKey, sessionToken, "us-east-1", clusterAudience)

// Azure managed identity, on an Azure workload: auth.NewAzureMsiTokenProvider("https://edelbyte.io", "")

defer p.Close() // a provider you pass is yours to close
qc, err := queryclient.New(clusterURL, queryclient.WithTokenProvider(p))
```

The other providers (Keycloak, OrgService service accounts, your own) and caching: [Authentication](docs/authentication.md#authentication).

### Interfaces

`queryclient.QueryClient` and `ingestclient.IngestClient` are the clients' interfaces; accept them to take any client or a fake.
They may gain methods in a minor release, so a type of your own embeds the interface to keep compiling:

```go
type fakeIngest struct {
    ingestclient.IngestClient // methods you don't override panic if called
    sent []string
}

func (f *fakeIngest) IngestStream(_ context.Context, database, table string, _ source.IngestionSource,
    _ ingestclient.IngestOptions) (ingestclient.IngestionResult, error) {
    f.sent = append(f.sent, database+"."+table)
    return ingestclient.IngestionResult{}, nil
}
```

## Samples

Start with the sample for your scenario; each is a program you run against a cluster ([how to run](samples/README.md#run)).
Where there is no program yet, the linked guide has the snippets.

| Scenario | Go to |
|---|---|
| First ingest and query: create a table, ingest rows, query them back | [samples/quickstart](samples/quickstart/main.go) |
| A query with a parameter | [samples/quickstart](samples/quickstart/main.go), [Query](docs/query.md) |
| Return before a unique-key table publishes | [samples/quickstart](samples/quickstart/main.go), [Answer before publication](docs/ingest.md#answer-before-publication) |
| An already-gzipped batch | [samples/quickstart](samples/quickstart/main.go), [Compression](docs/ingest.md#compression) |
| Read a failed call: where it failed, its status, whether to send it again | [samples/quickstart](samples/quickstart/main.go), [Errors](docs/errors.md#errors) |
| Many sources, several in flight, with a cap | [samples/ingest-many-sources](samples/ingest-many-sources/main.go), [Many concurrent calls](docs/query.md#many-concurrent-calls) |
| One client for several databases | [One client for many databases](docs/query.md#one-client-for-many-databases) |
| Streaming a large result | [Query](docs/query.md#query) |
| Know whether an ingest landed: tag, tracking, status query, wait | [Tracking an ingest](docs/ingest.md#tracking-an-ingest) |
| Sign in: OIDC, Entra, AWS IAM, Azure MSI, OrgService | [Authentication](docs/authentication.md#authentication); AWS STS web identity (EKS): [samples/README](samples/README.md#notes) |
| Tune or turn off retries, or retry a call yourself | [Retries](docs/errors.md#retries); [samples/README](samples/README.md#notes) |

## Documentation

Everything past the quick start is in the guides:

| Guide | What it covers |
|---|---|
| [Queries](docs/query.md) | KQL queries and management commands, streaming a large result, read-only execution, one client for many databases, many concurrent calls |
| [Ingest](docs/ingest.md) | Stream and file ingest, compression, tracking an ingest: tag, status query, wait |
| [Authentication](docs/authentication.md) | Your own callback or `TokenProvider`, discovery (RFC 9728), the first-party providers, OrgService service accounts, vendor libraries, caching with `DefaultTokenManager` |
| [Errors](docs/errors.md) | The failure classification: where a call failed, its status, whether to send it again; retries |
| [Transport and logging](docs/transport.md) | Closing clients, connection behaviour, logging |
| [Troubleshooting](TROUBLESHOOTING.md) | Symptoms, log lines, what to do |

## Not supported

The engine has no progressive results, no `.cancel query`, and no materialized views or external tables, so the SDK
offers none of them.

## What the SDK sends

The SDK sends requests only to the cluster URL you give it and to the token provider you pick, such as your OpenID
Connect issuer or the Azure instance metadata service. It sends no telemetry or usage data, and it never reads the OS
user name or the machine name. Logs stay in your process, in the `slog` logger you pass or `slog.Default()`. Besides
your queries, commands, data and token, each request to the cluster carries these headers:

- `x-client-request-id`: `EBGO.<operation>;<random UUID>`, or the id you set.
- `x-ms-app`: the application name, only when you set `ClientDetails.App` (`WithClientDetails`).
- `x-ms-user`: the user name, only when you set `ClientDetails.User`. The user `[none]` counts as not set.
- `x-ms-client-version`: `Edelbyte.Go.Client:<sdk version>`.
- `User-Agent`: `edelbyte-go/<sdk version>`.

The four client details headers go on query, management, streaming and ingest requests. A value outside printable ASCII
is sent with each such character replaced by `_`. Token, discovery and managed-identity requests keep the HTTP library's
own `User-Agent`.

## Development

`make build`, `make test`, `make ci`, `make e2e` (needs `EDELBYTE_CLUSTER_URL`; ingest e2e needs Docker). Layout and
internals: [DEVELOPING.md](DEVELOPING.md).
