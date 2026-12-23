package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ProtectedResourcePath is the RFC 9728 well-known path an Edelbyte cluster serves its
// protected-resource metadata on.
const ProtectedResourcePath = "/.well-known/oauth-protected-resource"

// defaultScopeSuffix is the Entra client-credentials scope suffix. An Edelbyte cluster advertises
// its acquisition target as "<audience>/.default" in scopes_supported.
const defaultScopeSuffix = "/.default"

// DefaultDiscoveryTimeout bounds a single metadata request. It matches the first-party
// cluster-side policy.
const DefaultDiscoveryTimeout = 10 * time.Second

// entraLoginHosts are the Entra login hosts an authorization_servers entry may use:
// login.microsoftonline.com, its sovereign-cloud equivalents on .us, .cn and .de, and the aliases
// a cluster's configurable Entra endpoint base URL may name. The v1 issuer host sts.windows.net is deliberately absent: a cluster never
// advertises it, and promoting it to an authority would hand a platform identity library a v1
// endpoint.
var entraLoginHosts = map[string]bool{
	"login.microsoftonline.com":        true,
	"login.microsoftonline.us":         true,
	"login.partner.microsoftonline.cn": true,
	"login.microsoftonline.de":         true,
	"login.microsoft.com":              true,
	"login.windows.net":                true,
}

// ProtectedResourceMetadata is a cluster's RFC 9728 protected-resource document.
//
// Only BearerMethodsSupported is guaranteed to be present on the wire: a cluster omits
// authorization_servers and scopes_supported entirely (rather than serving an empty array) when no
// matching provider is configured, and omits resource when it cannot resolve its own host. An
// absent list therefore decodes to nil and behaves as an empty one. Unknown fields are ignored so
// the gateway can add optional RFC 9728 fields without breaking clients.
//
// Resource is the resource identifier: the cluster's own origin, echoed per request. It is never a
// token scope. Use EntraScope for that.
type ProtectedResourceMetadata struct {
	Resource               string   `json:"resource"`
	AuthorizationServers   []string `json:"authorization_servers"`
	ScopesSupported        []string `json:"scopes_supported"`
	BearerMethodsSupported []string `json:"bearer_methods_supported"`

	// MetadataURL is the URL this document was fetched from. Empty for a document that was
	// decoded rather than fetched.
	MetadataURL string `json:"-"`
}

// EntraAuthority is a resolved Entra authority: an authorization-server issuer normalized for a
// platform identity library (the trailing "/v2.0" removed), plus the tenant it belongs to.
type EntraAuthority struct {
	Authority string
	TenantID  string
}

// DiscoveryErrorKind classifies a DiscoveryError. The kinds are stable identifiers shared across
// every Edelbyte SDK so the cross-SDK conformance suite can assert that all of them classify the
// same document identically.
type DiscoveryErrorKind string

// The discovery error kinds. Each points at a different fix: a broken endpoint, a misconfigured
// cluster, or missing caller configuration.
const (
	// KindMetadataNotPublished means the endpoint returned 404: nothing is served at that URL.
	// It is a configuration statement, not a fault. Note that a cluster with no providers
	// configured answers 200 with both advertised lists absent, so that case surfaces from the
	// Entra accessors rather than from the fetch.
	KindMetadataNotPublished DiscoveryErrorKind = "metadata_not_published"
	// KindMetadataUnavailable means the request failed, timed out, or returned another non-2xx.
	KindMetadataUnavailable DiscoveryErrorKind = "metadata_unavailable"
	// KindMetadataMalformed means the body was not a JSON object, or a field had the wrong type.
	KindMetadataMalformed DiscoveryErrorKind = "metadata_malformed"
	// KindNoDefaultScope means no scopes_supported entry ends in "/.default".
	KindNoDefaultScope DiscoveryErrorKind = "no_default_scope"
	// KindNoEntraAuthorizationServer means no advertised issuer is an Entra login host.
	KindNoEntraAuthorizationServer DiscoveryErrorKind = "no_entra_authorization_server"
	// KindAmbiguousEntraTenant means several Entra issuers are advertised, or every advertised issuer is
	// multi-tenant (common, organizations), and no tenant was given.
	KindAmbiguousEntraTenant DiscoveryErrorKind = "ambiguous_entra_tenant"
	// KindTenantNotAdvertised means the requested tenant is not among the advertised issuers.
	KindTenantNotAdvertised DiscoveryErrorKind = "tenant_not_advertised"
)

// maxErrorBodyExcerpt bounds how much of an unexpected response body is echoed into an error.
const maxErrorBodyExcerpt = 256

// DiscoveryError is a protected-resource discovery failure. Kind identifies what went wrong in a
// language-neutral way; Detail carries the advertised values that made resolution fail, so the
// message stays actionable.
type DiscoveryError struct {
	Kind        DiscoveryErrorKind
	MetadataURL string
	// StatusCode is the HTTP status when there was a response, otherwise zero.
	StatusCode int
	Detail     string
	Cause      error
}

func (e *DiscoveryError) Error() string {
	var b strings.Builder
	b.WriteString("protected-resource discovery: ")
	b.WriteString(string(e.Kind))
	if e.MetadataURL != "" {
		b.WriteString(" (")
		b.WriteString(e.MetadataURL)
		if e.StatusCode != 0 {
			fmt.Fprintf(&b, ", HTTP %d", e.StatusCode)
		}
		b.WriteString(")")
	} else if e.StatusCode != 0 {
		fmt.Fprintf(&b, " (HTTP %d)", e.StatusCode)
	}
	if e.Detail != "" {
		b.WriteString(": ")
		b.WriteString(e.Detail)
	}
	if e.Cause != nil {
		b.WriteString(": ")
		b.WriteString(e.Cause.Error())
	}
	return b.String()
}

func (e *DiscoveryError) Unwrap() error { return e.Cause }

// ProtectedResourceMetadataURL builds the RFC 9728 metadata URL for a cluster base URL.
//
// A root cluster URL uses the plain form; a cluster URL carrying a path uses the RFC 9728 section
// 3.1 path-inserted form, so the resource identifier the cluster echoes matches. A trailing slash
// is normalized away, keeping a root cluster on the plain form. The path is taken in its escaped
// form so percent-encoding survives byte-for-byte.
func ProtectedResourceMetadataURL(clusterURL string) (string, error) {
	raw := strings.TrimSpace(clusterURL)
	// A refusal quotes the URL only when it has no "@": a password with an unencoded "#", "?" or "/"
	// hides its userinfo from any text check. The parse error quotes the URL too, so it is not kept
	// as the cause either.
	credentials := strings.Contains(raw, "@")
	shown := strconv.Quote(raw)
	if credentials {
		shown = "(not shown: it may embed credentials)"
	}
	u, err := url.Parse(raw)
	if err != nil {
		de := &DiscoveryError{
			Kind:   KindMetadataMalformed,
			Detail: fmt.Sprintf("cluster URL %s is not a valid URL", shown),
		}
		if !credentials {
			de.Cause = err
		}
		return "", de
	}
	// An "@" that net/url did not read as userinfo is a password with an unencoded "#", "?" or "/":
	// "https://alice:123/pw@host" parses as host "alice", port 123, and the metadata URL, sent and
	// shown in errors, would carry the rest.
	if credentials && u.User == nil {
		return "", &DiscoveryError{
			Kind:   KindMetadataMalformed,
			Detail: fmt.Sprintf("cluster URL %s has an \"@\" outside its userinfo", shown),
		}
	}
	// Hostname(), not Host: Host is ":443" for a port-only authority, so a Host test alone let
	// "https://:443/db" through, and normalizeAuthority then elided the port too, leaving no host at
	// all. With a non-default port the client actually dialled the local machine.
	if scheme := strings.ToLower(u.Scheme); (scheme != "https" && scheme != "http") ||
		u.Host == "" || u.Hostname() == "" || !portIsValid(u) {
		return "", &DiscoveryError{
			Kind:   KindMetadataMalformed,
			Detail: fmt.Sprintf("cluster URL %s needs an http or https scheme and a host", shown),
		}
	}
	// The query client's rule: plaintext http only to a loopback host. Discovery must not relax it,
	// because the scope it returns decides which token is requested. The exact host is matched, never
	// a suffix, so "localhost.example.edelbyte.cloud" is refused. The detail does not echo the URL's
	// userinfo.
	if strings.EqualFold(u.Scheme, "http") && !dpatLoopbackHosts[strings.ToLower(u.Hostname())] {
		return "", &DiscoveryError{
			Kind:   KindMetadataMalformed,
			Detail: fmt.Sprintf("cluster URL host %q must use https; http is allowed only for loopback", u.Hostname()),
		}
	}
	// TrimRight, not TrimSuffix: the other six SDKs strip the whole run of trailing slashes, so a
	// cluster URL ending in "//" has to reach the plain form here too.
	path := strings.TrimRight(u.EscapedPath(), "/")
	return u.Scheme + "://" + normalizeAuthority(u) + ProtectedResourcePath + path, nil
}

// portIsValid reports whether u's port, if written at all, is a number in 0-65535. net/url only
// checks that a port is all digits, so ":99999" parses happily; the shared rule (and every other SDK)
// treats an out-of-range port as unusable rather than passing it to an identity library.
func portIsValid(u *url.URL) bool {
	port := u.Port()
	if port == "" {
		return true
	}
	value, err := strconv.Atoi(port)
	return err == nil && value >= 0 && value <= 65535
}

// normalizeAuthority returns host[:port] with an explicit default port, or a bare empty port (a
// trailing colon, "https://host:"), elided, per RFC 3986 section 6.2.3. url.URL.Host keeps whatever
// the caller wrote, while WHATWG URL (TypeScript), System.Uri (C#) and Ruby's URI all drop it, so the
// metadata URL would otherwise differ across SDKs for the same cluster URL.
func normalizeAuthority(u *url.URL) string {
	port := u.Port()
	// An empty port is a bare trailing colon; elide it exactly like an explicit default port so the
	// authority matches every other SDK. Both sites that call this (the cluster URL builder and
	// parseEntraIssuer) are fixed by this one branch.
	if port == "" ||
		(strings.EqualFold(u.Scheme, "https") && port == "443") ||
		(strings.EqualFold(u.Scheme, "http") && port == "80") {
		host := u.Hostname()
		if strings.Contains(host, ":") {
			// Hostname() strips the brackets from an IPv6 literal; without them the URL is invalid.
			return "[" + host + "]"
		}
		return host
	}
	return u.Host
}

// DiscoverProtectedResource fetches and parses a cluster's RFC 9728 protected-resource document.
//
// The request is unauthenticated: the endpoint is readable without a token, and sending a stale or
// invalid one must never be able to break discovery. Redirects are not followed, because the
// endpoint is operator-supplied and a redirect to another host must not be chased while deciding
// where to send a token.
//
// Pass nil for httpClient to use a default one. A supplied client is shallow-copied so its
// transport, proxy, and TLS settings are inherited while the redirect policy and a bounded timeout
// are enforced; the caller's client is never mutated.
//
// A 404 yields a *DiscoveryError with KindMetadataNotPublished, kept distinct from other failures
// because it separates an endpoint that is not served from a fault.
//
// Note that a document does not prove authentication is enforced: it is projected from the
// cluster's provider configuration regardless of its auth mode. Discovery answers what to acquire;
// a 401 answers whether you must.
func DiscoverProtectedResource(
	ctx context.Context,
	clusterURL string,
	httpClient *http.Client,
) (*ProtectedResourceMetadata, error) {
	metadataURL, err := ProtectedResourceMetadataURL(clusterURL)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, metadataURL, nil)
	if err != nil {
		return nil, &DiscoveryError{
			Kind: KindMetadataUnavailable, MetadataURL: metadataURL, Cause: err,
		}
	}
	req.Header.Set("Accept", "application/json")

	resp, err := discoveryHTTPClient(httpClient).Do(req)
	if err != nil {
		return nil, &DiscoveryError{
			Kind: KindMetadataUnavailable, MetadataURL: metadataURL, Cause: err,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return nil, &DiscoveryError{
			Kind:        KindMetadataNotPublished,
			MetadataURL: metadataURL,
			StatusCode:  resp.StatusCode,
			Detail:      "no protected-resource metadata is served at this URL",
		}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &DiscoveryError{
			Kind: KindMetadataUnavailable, MetadataURL: metadataURL, StatusCode: resp.StatusCode,
		}
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &DiscoveryError{
			Kind: KindMetadataUnavailable, MetadataURL: metadataURL, Cause: err,
		}
	}

	meta, err := ParseProtectedResourceMetadata(body)
	if err != nil {
		if de, ok := err.(*DiscoveryError); ok {
			de.MetadataURL = metadataURL
		}
		return nil, err
	}
	meta.MetadataURL = metadataURL
	return meta, nil
}

// ParseProtectedResourceMetadata decodes a protected-resource document. Exported so a caller that
// already holds the bytes (a recorded response, a conformance fixture) can resolve from them.
func ParseProtectedResourceMetadata(body []byte) (*ProtectedResourceMetadata, error) {
	// Probe for a JSON object first. Unmarshalling "null" into a struct succeeds and leaves it
	// zero-valued, which would turn a broken endpoint into an apparently empty document; the same
	// goes for a body that is valid JSON but not an object.
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(body, &probe); err != nil {
		return nil, &DiscoveryError{
			Kind:   KindMetadataMalformed,
			Detail: excerpt(body),
			Cause:  err,
		}
	}
	if probe == nil {
		return nil, &DiscoveryError{
			Kind:   KindMetadataMalformed,
			Detail: "the document is not a JSON object: " + excerpt(body),
		}
	}

	var meta ProtectedResourceMetadata
	if err := json.Unmarshal(body, &meta); err != nil {
		return nil, &DiscoveryError{
			Kind:   KindMetadataMalformed,
			Detail: excerpt(body),
			Cause:  err,
		}
	}
	return &meta, nil
}

// discoveryHTTPClient returns a client that enforces the discovery transport policy without
// mutating the caller's client.
func discoveryHTTPClient(hc *http.Client) *http.Client {
	out := &http.Client{}
	if hc != nil {
		copied := *hc
		out = &copied
	}
	if out.Timeout == 0 {
		out.Timeout = DefaultDiscoveryTimeout
	}
	out.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return out
}

// EntraScope returns the scope to request from Entra, taken verbatim from scopes_supported.
//
// It selects entries ending in "/.default", preferring one that starts with "api://". The value is
// never constructed by concatenation, and never derived from Resource or from the cluster URL:
// doing that is what makes Entra fail sign-in with AADSTS500011.
//
// Exactly one scope is requested. A cluster advertises "<audience>/.default" alongside
// "<audience>/access_as_user", and Entra rejects a token request that combines them.
func (m *ProtectedResourceMetadata) EntraScope() (string, error) {
	fallback := ""
	for _, scope := range m.ScopesSupported {
		if !strings.HasSuffix(scope, defaultScopeSuffix) {
			continue
		}
		if strings.HasPrefix(scope, "api://") {
			return scope, nil
		}
		if fallback == "" {
			fallback = scope
		}
	}
	if fallback != "" {
		return fallback, nil
	}
	return "", &DiscoveryError{
		Kind:        KindNoDefaultScope,
		MetadataURL: m.MetadataURL,
		Detail: fmt.Sprintf(
			"no scopes_supported entry ends in %q; advertised: %s",
			defaultScopeSuffix, formatList(m.ScopesSupported),
		),
	}
}

// EntraAudience returns the resolved Entra scope with one trailing "/.default" removed, for token
// APIs that take a resource or audience and append the suffix themselves.
func (m *ProtectedResourceMetadata) EntraAudience() (string, error) {
	scope, err := m.EntraScope()
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(scope, defaultScopeSuffix), nil
}

// EntraTenants returns the tenant identifiers of every advertised Entra authorization server, in
// document order. Entra issuers precede non-Entra ones, so a client that reads only the first entry never lands on
// an IdP whose scopes this document does not describe. The order does not rank the Entra tenants
// against each other: a cluster refuses a configuration in which two Entra providers pin different
// audiences, so the advertised scope is valid for every tenant listed here, and the document cannot
// say which one you hold credentials for.
func (m *ProtectedResourceMetadata) EntraTenants() []string {
	issuers := m.entraIssuers()
	tenants := make([]string, 0, len(issuers))
	for _, issuer := range issuers {
		tenants = append(tenants, issuer.TenantID)
	}
	return tenants
}

// EntraAuthority resolves the Entra authority to authenticate against.
//
// Pass a tenant identifier to select a specific advertised issuer. An issuer for exactly that tenant
// wins, host included. Failing that, a multi-tenant issuer ("common" or "organizations", any case)
// accepts any tenant, so the authority is the caller's own tenant on that issuer's host; "consumers"
// is personal accounts only and is not a wildcard. Pass an empty string for no
// preference. With no preference and several advertised Entra tenants this fails with
// KindAmbiguousEntraTenant rather than picking one, because first-match is correct only by list
// ordering and choosing wrong surfaces as an opaque sign-in error far from its cause. The error
// names every candidate, so the fix is a one-line configuration change.
func (m *ProtectedResourceMetadata) EntraAuthority(tenantID string) (EntraAuthority, error) {
	issuers := m.entraIssuers()
	if len(issuers) == 0 {
		return EntraAuthority{}, &DiscoveryError{
			Kind:        KindNoEntraAuthorizationServer,
			MetadataURL: m.MetadataURL,
			Detail: fmt.Sprintf(
				"no advertised authorization server is an Entra login host; advertised: %s",
				formatList(m.AuthorizationServers),
			),
		}
	}

	if tenantID != "" {
		for _, issuer := range issuers {
			if strings.EqualFold(issuer.TenantID, tenantID) {
				return issuer, nil
			}
		}
		// A multi-tenant issuer names no tenant, so no tenant can equal it; it accepts any of them.
		// The authority is then the caller's own tenant on that issuer's host.
		for _, issuer := range issuers {
			if isMultiTenantIssuer(issuer.TenantID) {
				host := issuer.Authority[:strings.LastIndex(issuer.Authority, "/")]
				return EntraAuthority{Authority: host + "/" + tenantID, TenantID: tenantID}, nil
			}
		}
		return EntraAuthority{}, &DiscoveryError{
			Kind:        KindTenantNotAdvertised,
			MetadataURL: m.MetadataURL,
			Detail: fmt.Sprintf(
				"tenant %q is not advertised by this cluster; advertised tenants: %s",
				tenantID, formatList(m.EntraTenants()),
			),
		}
	}

	// Every advertised issuer is multi-tenant: the document names no tenant, and a sign-in needs one.
	// Returning the common authority would fail later at Entra, far from the cause.
	allMultiTenant := true
	for _, issuer := range issuers {
		allMultiTenant = allMultiTenant && isMultiTenantIssuer(issuer.TenantID)
	}
	if allMultiTenant {
		return EntraAuthority{}, &DiscoveryError{
			Kind:        KindAmbiguousEntraTenant,
			MetadataURL: m.MetadataURL,
			Detail: fmt.Sprintf(
				"this cluster accepts any Entra tenant (advertised: %s); pass the tenant you hold "+
					"credentials for",
				formatList(m.EntraTenants()),
			),
		}
	}
	if len(issuers) == 1 {
		return issuers[0], nil
	}
	return EntraAuthority{}, &DiscoveryError{
		Kind:        KindAmbiguousEntraTenant,
		MetadataURL: m.MetadataURL,
		Detail: fmt.Sprintf(
			"this cluster advertises %d Entra tenants (%s); pass the one you hold "+
				"credentials for. The advertised scope is valid for all of them, so the "+
				"document cannot tell them apart; the first advertised tenant is %s",
			len(issuers), formatList(m.EntraTenants()), issuers[0].TenantID,
		),
	}
}

// isMultiTenantIssuer reports whether an advertised Entra "tenant" is not one tenant: common accepts
// work, school and personal accounts and organizations any work or school tenant, so a cluster
// advertising either accepts any tenant.
func isMultiTenantIssuer(tenant string) bool {
	return strings.EqualFold(tenant, "common") || strings.EqualFold(tenant, "organizations")
}

// entraIssuers returns the advertised authorization servers that are Entra login hosts, in
// document order, normalized for a platform identity library.
func (m *ProtectedResourceMetadata) entraIssuers() []EntraAuthority {
	var out []EntraAuthority
	for _, raw := range m.AuthorizationServers {
		issuer, ok := parseEntraIssuer(raw)
		if ok {
			out = append(out, issuer)
		}
	}
	return out
}

// parseEntraIssuer normalizes an issuer URL into an EntraAuthority, reporting whether it is an
// Entra login host at all. The trailing "/v2.0" the cluster advertises is removed, because the
// platform identity libraries expect a bare "https://<login-host>/<tenant>" authority.
func parseEntraIssuer(raw string) (EntraAuthority, bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return EntraAuthority{}, false
	}
	if !entraLoginHosts[strings.ToLower(u.Hostname())] {
		return EntraAuthority{}, false
	}
	// A scheme-relative issuer ("//login.microsoftonline.com/...") parses with a host but no scheme,
	// and interpolating that empty scheme below would hand a platform identity library "://host".
	// Only https is accepted: an OAuth issuer is an https URL (RFC 8414), and the authority is where the
	// client secret goes, so an http issuer is ignored as if the document had not advertised it.
	// portIsValid, not net/url alone: net/url accepts ":99999" as all-digits, so an out-of-range port
	// has to be range-checked here as well. Wiring it only into ProtectedResourceMetadataURL left this
	// sibling resolving a garbage port into an authority handed to an identity library, and making a
	// document ambiguous that should resolve cleanly.
	if !strings.EqualFold(u.Scheme, "https") || !portIsValid(u) {
		return EntraAuthority{}, false
	}

	path := strings.TrimRight(u.EscapedPath(), "/")
	if trimmed, ok := trimSuffixFold(path, "/v2.0"); ok {
		path = trimmed
	}
	path = strings.TrimRight(path, "/")

	tenant := ""
	if idx := strings.LastIndex(path, "/"); idx >= 0 {
		tenant = path[idx+1:]
	}
	// normalizeAuthority, not u.Host: an explicit default port has to be elided here too. Wiring it
	// only into ProtectedResourceMetadataURL left this sibling keeping ":443", so one document
	// resolved to two different authority strings across the SDKs.
	return EntraAuthority{
		Authority: u.Scheme + "://" + normalizeAuthority(u) + path,
		TenantID:  tenant,
	}, true
}

// trimSuffixFold removes suffix from s case-insensitively, reporting whether it was present.
func trimSuffixFold(s, suffix string) (string, bool) {
	if len(s) >= len(suffix) && strings.EqualFold(s[len(s)-len(suffix):], suffix) {
		return s[:len(s)-len(suffix)], true
	}
	return s, false
}

func formatList(values []string) string {
	if len(values) == 0 {
		return "(none)"
	}
	return "[" + strings.Join(values, ", ") + "]"
}

func excerpt(body []byte) string {
	if len(body) <= maxErrorBodyExcerpt {
		return string(body)
	}
	return string(body[:maxErrorBodyExcerpt]) + "..."
}
