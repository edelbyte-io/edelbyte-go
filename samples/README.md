# Edelbyte Go SDK samples

Pick by scenario: [the table in the README](../README.md#samples). The programs:

| Sample | Shows |
|---|---|
| [quickstart/](quickstart/main.go) | Create a table, ingest rows with `StreamSource` and an already-gzipped batch, query them back, query with a parameter, ingest without waiting for publication, read a failed call: where it failed, its status, whether to send it again; drop the table |
| [ingest-many-sources/](ingest-many-sources/main.go) | Send many sources one at a time and several at once, and compare the time |
| [streaming/](streaming/main.go) | Read a query as a stream, table by table and row by row; a result the engine cut at its record limit returns its error from the read of the end of the rows |

## Run

Each needs a running cluster:

```bash
export EDELBYTE_CLUSTER_URL=https://mycluster.edelbyte.cloud
export EDELBYTE_TOKEN=<token>
export EDELBYTE_DATABASE=default  # optional

cd samples/quickstart && go run .
```

Each sample is a module of its own. Here it builds against this tree with `replace go.edelbyte.io/sdk => ../..`
([DEVELOPING.md](../DEVELOPING.md#layout)); in your project, `go get go.edelbyte.io/sdk` instead.

The API the samples use: [README.md](../README.md) ([quick start](../README.md#quick-start),
[ingest](../docs/ingest.md#ingest), [authentication](../docs/authentication.md#authentication)).

## Notes

**Rows.** Typed accessors: `GetString`, `GetLong`, `GetDouble`, `GetBool`, `GetInstant`, `GetDuration`, `GetObject`,
`GetParsed`, `GetRawJSON`, `IsNull`. A missing column is an error, not a zero value; the samples' `_` discards are for
brevity only.

**Retrying.** The SDK retries by itself ([Retries](../docs/errors.md#retries)). For a loop of your own, set `NoRetry()`, use a retry library and stop on a permanent error
([the rule](../docs/errors.md#errors)): wrap it with `backoff.Permanent(err)` (`github.com/cenkalti/backoff`) or
`retry.Unrecoverable(err)` (`github.com/avast/retry-go`).

```go
var f queryclient.Error
if errors.As(err, &f) && f.Permanent() {
    return backoff.Permanent(err) // sending it again cannot succeed
}
return err // a 503, a 429, a reset, a deadline: the library tries again
```

**AWS STS (`AssumeRoleWithWebIdentity`)**: the role comes from a web identity token, for example an EKS service
account. The AWS SDK v2 gets and renews the temporary credentials, and `AwsIamTokenProvider` signs each proof with them
([AWS IAM](../docs/authentication.md#first-party-providers)). Do not send the STS session token as a bearer token: the cluster does
not accept it, and it is an AWS credential.

```go
// go get github.com/aws/aws-sdk-go-v2/config github.com/aws/aws-sdk-go-v2/credentials/stscreds github.com/aws/aws-sdk-go-v2/service/sts
cfg, err := config.LoadDefaultConfig(ctx)
if err != nil {
    return err
}
creds := aws.NewCredentialsCache(
    stscreds.NewWebIdentityRoleProvider(sts.NewFromConfig(cfg), "arn:aws:iam::123456789012:role/my-role",
        stscreds.IdentityTokenFile("/var/run/secrets/eks.amazonaws.com/serviceaccount/token")),
    // Renew well before expiry, so no proof outlives the credentials that signed it (a proof lives 300 s).
    func(o *aws.CredentialsCacheOptions) { o.ExpiryWindow = 10 * time.Minute },
)
provider := auth.NewUserTokenProvider("aws-web-identity", func(ctx context.Context, req auth.TokenRequest) (auth.AccessToken, error) {
    c, err := creds.Retrieve(ctx) // calls STS only when the cached credentials are about to expire
    if err != nil {
        return auth.AccessToken{}, err
    }
    p, err := auth.NewAwsIamTokenProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken,
        "us-east-1", "my-cluster.example.com")
    if err != nil {
        return auth.AccessToken{}, err
    }
    return p.GetToken(ctx, req) // a local signature, no network call
})
```

Each call signs a fresh proof locally, so no `DefaultTokenManager` is needed.
