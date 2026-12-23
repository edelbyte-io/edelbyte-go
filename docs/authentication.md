# Authentication

You bring the token; the SDK sends it with every request and bundles no identity-provider library.

| Type | Use |
|---|---|
| `TokenProvider` | the interface `WithTokenProvider` takes |
| `UserTokenProvider` | wraps your callback; no cache |
| `StaticTokenProvider` | a fixed token (`WithToken` is the shortcut) |
| `NoOp` | no authentication |
| `OIDCTokenProvider`, `AwsIamTokenProvider`, `AzureMsiTokenProvider`, two OrgService providers | first-party providers |
| `DefaultTokenManager` | a cache for a provider without one |

```go
type AccessToken struct {
    Token     string
    Scheme    string     // empty means "Bearer"
    ExpiresAt *time.Time // nil: does not expire, or the supplier manages expiry
}
```

The clients send `Authorization: <Scheme> <token>`.

```go
provider := auth.NewUserTokenProvider("my-idp", func(ctx context.Context, req auth.TokenRequest) (auth.AccessToken, error) {
    raw, err := myTokenLib.AcquireToken(ctx, req.Audience)
    if err != nil {
        return auth.AccessToken{}, err
    }
    return auth.AccessToken{Token: raw.Value, ExpiresAt: &raw.ExpiresAt}, nil
})
qc, err := queryclient.New(clusterURL, queryclient.WithTokenProvider(provider))
```

For your own cache key or tenant routing, implement `TokenProvider` (`GetToken`, `CacheKeyFor`, `Close`).
`TokenRequest.Audience` is a cache key, not a scope, and the clients leave it empty.

### Discovery (RFC 9728)

A cluster publishes the token it wants at `GET {cluster}/.well-known/oauth-protected-resource`. Ask it; don't guess:

```go
meta, err := auth.DiscoverProtectedResource(ctx, clusterURL, nil)
scope, err := meta.EntraScope()                 // "api://<app-id>/.default", request verbatim
audience, err := meta.EntraAudience()           // "api://<app-id>"
authority, err := meta.EntraAuthority(tenantID) // "https://login.microsoftonline.com/<tenant>"
```

- The cluster URL must be `https`; `http` only to loopback (`localhost`, `127.0.0.1`, `::1`), else `KindMetadataMalformed`
  before any request. An advertised Entra issuer that is not `https` is ignored.
- `meta.Resource` is the cluster's origin, not a scope. A scope built from it fails with `AADSTS500011`.
- Several tenants: `EntraAuthority("")` fails with `KindAmbiguousEntraTenant`; pass yours. `EntraTenants()` lists them.
- A cluster that advertises `common` or `organizations` accepts any tenant: `EntraAuthority(tenantID)` returns your
  tenant on that issuer's host, and `EntraAuthority("")` fails with `KindAmbiguousEntraTenant`, because a sign-in
  needs a tenant. `consumers` is personal accounts only and is not a wildcard.
- A document does not mean auth is enforced; a 401 does. A `404` is `KindMetadataNotPublished`, a configuration
  statement. Failures are `*DiscoveryError` with a `Kind` shared by all Edelbyte SDKs.
- Served `no-store`: keep the scope in memory, do not persist the document.

A 401 carries the same answer: `auth.ParseBearerChallenge(resp.Header.Values("WWW-Authenticate"))` gives `Scope`
(identical to the document's) and `ResourceMetadata`. `ErrorDescription` may echo claims: show it, do not parse it.

### First-party providers

OIDC, Azure MSI and both OrgService providers cache like `DefaultTokenManager`; `Close` stops their refresh. A token
without a lifetime expires at its JWT `exp`, else after 5 minutes. Every constructor validates before any request and
returns `*auth.AuthError` (OrgService: `*auth.DpatConfigError`).

**OIDC** (Keycloak issuer: `https://<host>/realms/<realm>`):

```go
p, err := auth.NewOIDCTokenProvider(issuerURL, clientID, clientSecret, []string{"openid"}, nil /* *http.Client */)
```

The token endpoint is discovered from `{issuerURL}/.well-known/openid-configuration` and kept. Issuer and token
endpoint must be https (the secret goes in Basic auth); plain http only to loopback.

**Microsoft Entra** is OIDC with the v2.0 issuer and the discovered scope:

```go
scope, err := meta.EntraScope()
p, err := auth.NewOIDCTokenProvider("https://login.microsoftonline.com/"+tenantID+"/v2.0",
    clientID, clientSecret, []string{scope}, nil)
```

Without `/v2.0`, Entra names the v1 endpoint, which takes no scope. A sovereign cloud uses its own login host. The
scope is the cluster's app identifier URI (`api://<app-id>`), never its hostname: `https://<cluster>/.default` fails
sign-in with `AADSTS500011`.

**AWS IAM** proves an assumed IAM role with a SigV4-presigned `sts:GetCallerIdentity`, which the gateway checks with
STS; the secret key never leaves your process. It is sent with the scheme `Edelbyte-AwsIam` (`auth.AwsIamScheme`), not
`Bearer`, which the clients handle.

```go
p, err := auth.NewAwsIamTokenProvider(accessKeyID, secretAccessKey,
    sessionToken,             // required: long-lived IAM-user keys are rejected
    "us-east-1",              // STS region
    "my-cluster.example.com", // the cluster's expected_audience
)
```

It does not resolve credentials: pass temporary ones, or build it per call inside a `UserTokenProvider` from a caching
source such as `aws.NewCredentialsCache` (one local signature, no network call). Each proof expires after 300 s.

**Azure managed identity**, through IMDS, on an Azure workload with an identity:

```go
audience, err := meta.EntraAudience() // from discovery: the resource IMDS issues the token for
p, err := auth.NewAzureMsiTokenProvider(audience, "")          // system-assigned
p, err = auth.NewAzureMsiTokenProvider(audience, "<client-id>") // user-assigned
```

#### OrgService service accounts

A long-lived Tier-1 credential is exchanged for a short-lived access token, used as a bearer token. The OrgService token
endpoint is independent of the cluster URL. Renewal is a re-exchange, so the credential must stay available; revoking
it takes effect within one token lifetime.

```go
provider, err := auth.NewOrgServiceSharedSecretTokenProvider(auth.OrgServiceSharedSecretConfig{
    Endpoint:         "https://<orgservice-host>/v1/auth/token", // https required
    ServiceAccountID: "svc-ingest-prod",
    SharedSecret:     os.Getenv("EDELBYTE_SA_SECRET"),
})
if err != nil {
    return err // configuration error: nothing was sent
}
defer provider.Close()
```

With an Ed25519 key, the SDK signs an assertion naming the account; `RequestCredential` still authenticates the
request, so this is delegation, not keypair-only auth. Its `aud` is `{STSIssuer}/v1/auth/token`, which the SDK builds;
`STSIssuer` is a third URL.

```go
provider, err := auth.NewOrgServiceAssertionTokenProvider(auth.OrgServiceAssertionConfig{
    Endpoint:          "https://<orgservice-host>/v1/auth/token",
    STSIssuer:         "https://<sts-issuer>",
    ServiceAccountID:  "prin_<uuid>",                   // the Principal id
    RequestCredential: os.Getenv("EDELBYTE_SA_SECRET"), // authenticates the request
    Kid:               "my-key",                        // as registered
    PrivateKeyPEM:     string(pemBytes),                // PKCS#8, Ed25519
})
```

Only a human can register the public key. Every assertion rejection is the same opaque 401 and is not retried
(`DpatCredentialRejected`); the provider's `DEBUG` log shows the `kid`, `aud`, `iss`/`sub`, `iat` and `exp` sent.
`*auth.DpatError` has `Kind` (`transient`, `credential_rejected`, `malformed_response`) and `Retryable()`.

### Vendor libraries

Bridge one into `UserTokenProvider`; the SDK depends on none. Azure Identity, with the discovered scope:

```go
cred, err := azidentity.NewDefaultAzureCredential(nil)
scope, err := meta.EntraScope() // once, at setup; never from the cluster URL

provider := auth.NewUserTokenProvider("azure-default", func(ctx context.Context, req auth.TokenRequest) (auth.AccessToken, error) {
    tok, err := cred.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{scope}})
    if err != nil {
        return auth.AccessToken{}, err
    }
    return auth.AccessToken{Token: tok.Token, ExpiresAt: &tok.ExpiresOn}, nil
})
```

Azure Identity and the AWS SDK cache themselves: do not add `DefaultTokenManager`.

### DefaultTokenManager

A `DefaultTokenManager` is built from a token provider and a token cache, here the in-memory one:

```go
manager := auth.NewDefaultTokenManager(myProvider, auth.NewInMemoryTokenCache())
```

Caches per key and refreshes in the background at max(expiry − 5 min, half the life left after a 2-minute skew): a
1 h token after 55 min, a 300 s token after 90 s. A refresh gets 30 s; after a failure the next waits 30 s. The
clients call `Invalidate` on a 401; a caching provider of your own implements `auth.TokenManager` for that call.

Token problems: [TROUBLESHOOTING.md](../TROUBLESHOOTING.md#authentication).
