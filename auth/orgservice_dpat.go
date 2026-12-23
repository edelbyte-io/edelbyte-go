package auth

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// OrgService token acquisition: the pieces both mechanisms share.
//
// A long-lived Tier-1 credential is exchanged for a short-lived Tier-2 access
// token (a delegated principal access token) via RFC 8693 token exchange, and
// that token is then sent as an ordinary bearer token. It is opaque to this SDK:
// nothing here decodes it.

// dpatTokenExchangePath is what OrgService appends to its issuer to form the
// audience it verifies an assertion against. Lives with the wire binding.
const dpatTokenExchangePath = "/v1/auth/token"

// subjectTokenType is the RFC 8693 subject-token type OrgService requires.
// NOT the RFC 7523 client-assertion URN, and not omitted — either routes the
// body down the opaque-credential path instead of assertion verification and
// fails with the same 401.
const subjectTokenType = "urn:ietf:params:oauth:token-type:jwt"

// dpatMaxLifetimeSeconds bounds an accepted expires_in. Generous against the
// 3600s OrgService actually returns; the point is to reject a nonsense value,
// not to second-guess a plausible one. An unbounded lifetime would also break
// the documented property that revoking the Tier-1 credential takes effect
// within one token lifetime (DPAT-22).
const dpatMaxLifetimeSeconds = 24 * 60 * 60

// dpatMaxEchoedValue bounds a server-supplied value echoed into a message.
// The value comes from the token endpoint; an unbounded one carrying newlines
// would let a hostile response forge records in the caller's log store
// (CWE-117, DPAT-21).
const dpatMaxEchoedValue = 32

// dpatMaxAssertionLifetime is OrgService's ceiling: exp - iat must be <= 300s,
// checked against the server's clock.
const dpatMaxAssertionLifetime = 300 * time.Second

// DefaultAssertionLifetime is kept below the 300s server ceiling rather than at
// it: exp - now(server) is checked independently of exp - iat, so any client
// clock lead eats into the same budget from the other side.
const DefaultAssertionLifetime = 4 * time.Minute

// dpatPrincipalIDPrefix is the documented format of a service account's
// Principal id.
const dpatPrincipalIDPrefix = "prin_"

// dpatServiceAccountSecretPrefix is OrgService's service-account secret prefix.
const dpatServiceAccountSecretPrefix = "sat_"

// dpatMaxKidLength sits comfortably above a 43-character base64url SHA-256 and
// far below any bearer credential.
const dpatMaxKidLength = 128

// dpatKidPunctuation is the non-alphanumeric set a key id may contain.
const dpatKidPunctuation = "._~-"

// dpatLoopbackHosts are the exact hosts the plaintext test exception admits.
// Matched whole, never as a suffix, so 127.0.0.1.evil.example.com is rejected.
var dpatLoopbackHosts = map[string]bool{
	"127.0.0.1": true,
	"localhost": true,
	"::1":       true,
	"[::1]":     true,
}

// DpatErrorKind classifies an exchange failure. Callers branch on the kind, not
// on message text.
type DpatErrorKind string

const (
	// DpatTransient is retryable: unreachable, timeout, 5xx, rate-limited, or a
	// failure to mint the subject assertion.
	DpatTransient DpatErrorKind = "transient"
	// DpatCredentialRejected is terminal. Retrying burns rate limit and never
	// succeeds. Covers a wrong secret, a revoked account, and every assertion
	// defect — OrgService returns one indistinguishable 401 for all of them.
	DpatCredentialRejected DpatErrorKind = "credential_rejected"
	// DpatMalformedResponse means the exchange succeeded at the HTTP level but
	// the response is unusable. Never folded into DpatTransient and retried.
	DpatMalformedResponse DpatErrorKind = "malformed_response"
)

// DpatError is a classified OrgService token exchange failure.
//
// Detail never contains a credential, and Cause is never a third-party error
// whose message could quote the request — see scrubbedCause.
type DpatError struct {
	Kind       DpatErrorKind
	Detail     string
	StatusCode int
	RetryAfter *time.Duration
	Cause      error
}

func (e *DpatError) Error() string {
	if e.StatusCode != 0 {
		return fmt.Sprintf("orgservice token exchange [%s] (HTTP %d): %s", e.Kind, e.StatusCode, e.Detail)
	}
	return fmt.Sprintf("orgservice token exchange [%s]: %s", e.Kind, e.Detail)
}

func (e *DpatError) Unwrap() error { return e.Cause }

// Retryable reports whether retrying the same call could succeed.
func (e *DpatError) Retryable() bool { return e.Kind == DpatTransient }

// DpatConfigError is a construction-time configuration failure — error class
// (a): raised before any network I/O.
//
// Its message names the field and the requirement and NEVER echoes the value.
// Any value reaching a validator may be a credential (a transposed argument is
// the common case), and a credential-bearing URL is exactly the shape most
// likely to also be malformed.
type DpatConfigError struct {
	Field       string
	Requirement string
}

func (e *DpatConfigError) Error() string {
	return fmt.Sprintf("orgservice token provider: %s %s", e.Field, e.Requirement)
}

// describeValue is a content-free description of a rejected value: enough to
// tell a misconfiguration from a typo, with nothing quoted.
func describeValue(value string) string { return fmt.Sprintf("(%d chars)", len(value)) }

// validateHTTPSURL requires an absolute https URL, or plaintext http on an
// exact loopback host when allowPlaintextLoopback.
//
// No message here echoes value. The userinfo check runs textually, BEFORE
// parsing: url.Parse rejects a password containing a space or a control
// character before any structural check could see it, and the parse error's own
// message quotes the input, which is why it is not wrapped either.
func validateHTTPSURL(value, field string, allowPlaintextLoopback bool) (*url.URL, error) {
	if strings.TrimSpace(value) == "" {
		return nil, &DpatConfigError{Field: field, Requirement: "must not be blank"}
	}
	if authorityHasUserInfo(value) {
		return nil, &DpatConfigError{Field: field, Requirement: "must not embed credentials in the URL"}
	}
	parsed, err := url.Parse(value)
	if err != nil {
		return nil, &DpatConfigError{
			Field:       field,
			Requirement: "is not a valid URL " + describeValue(value),
		}
	}
	if !parsed.IsAbs() || parsed.Host == "" {
		return nil, &DpatConfigError{
			Field:       field,
			Requirement: "must be an absolute URL with a host " + describeValue(value),
		}
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme == "https" {
		return parsed, nil
	}
	// The exception relaxes the scheme to http specifically, never to "any
	// non-https scheme" (DPAT-24, manifest tlsException.schemeExceptionIsHttpOnly).
	if allowPlaintextLoopback && scheme == "http" && dpatLoopbackHosts[strings.ToLower(parsed.Hostname())] {
		return parsed, nil
	}
	return nil, &DpatConfigError{
		Field:       field,
		Requirement: fmt.Sprintf("must use https so credentials are never sent in plaintext (scheme %q)", scheme),
	}
}

// authorityHasUserInfo reports whether the authority of a raw URL carries
// userinfo, decided on the string. Textual on purpose: this has to hold for
// inputs url.Parse cannot parse, which is precisely where a credential-bearing
// URL lands. Any run of slashes or backslashes after the scheme counts ("https:/user:pw@host",
// "https:\/user:pw@host"), and tab, CR and LF are ignored.
func authorityHasUserInfo(value string) bool {
	s := strings.NewReplacer("\t", "", "\r", "", "\n", "").Replace(value)
	if i := strings.Index(s, ":"); i >= 0 {
		s = s[i+1:]
	}
	s = strings.TrimLeft(s, `/\`)
	if i := strings.IndexAny(s, `/\?#`); i >= 0 {
		s = s[:i]
	}
	return strings.Contains(s, "@")
}

// requireOpaqueValue accepts an identifier or credential that travels verbatim
// to OrgService: non-blank, and free of whitespace and control characters that
// would corrupt a header, a claim, or a cache key.
//
// The whitespace rule is not cosmetic. A secret with a trailing newline — the
// classic result of reading it from a file or a CI secret — is interpolated
// into an Authorization header, and net/http rejects such a header with an
// error that quotes the value.
func requireOpaqueValue(value, field string) (string, error) {
	if value == "" {
		return "", &DpatConfigError{Field: field, Requirement: "must not be blank"}
	}
	for _, r := range value {
		if r == ' ' || r == '\t' || r == '\n' || r == '\r' || r < 0x20 || r == 0x7f {
			return "", &DpatConfigError{
				Field:       field,
				Requirement: "must not contain whitespace or control characters",
			}
		}
	}
	return value, nil
}

// validatePrincipalID requires the prin_ Principal id form.
//
// For sa_assertion this value becomes the assertion's iss and sub verbatim and
// OrgService compares it literally, so a display name is indistinguishable from
// garbage to the verifier. The prefix check turns that mistake into a
// construction error naming the fix.
func validatePrincipalID(value string) (string, error) {
	validated, err := requireOpaqueValue(value, "serviceAccountID")
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(validated, dpatPrincipalIDPrefix) {
		return "", &DpatConfigError{
			Field: "serviceAccountID",
			Requirement: "must be the service account's Principal id, which OrgService returns as " +
				"principal_id and formats as " + dpatPrincipalIDPrefix + "<uuid> — not a display name " +
				describeValue(validated),
		}
	}
	return validated, nil
}

// validateKid constrains kid to what a key identifier actually looks like.
//
// kid and the Tier-1 credential are adjacent strings, so swapping them is
// silent — and it puts a live credential into the JWS kid header, which is
// logged and sent on the wire. Both rules below are required: a positive
// charset alone admits "sat_…" (it satisfies the charset), and a "sat_"
// blacklist alone admits a session token, which the feature documents as a
// valid requestCredential.
func validateKid(kid string, requestCredential secret) (string, error) {
	validated, err := requireOpaqueValue(kid, "kid")
	if err != nil {
		return "", err
	}
	if requestCredential.expose() == validated {
		return "", &DpatConfigError{
			Field: "kid",
			Requirement: "must not equal requestCredential — these arguments look interchangeable but " +
				"are not: kid is a public key identifier, requestCredential is a secret",
		}
	}
	if len(validated) > dpatMaxKidLength {
		return "", &DpatConfigError{
			Field: "kid",
			Requirement: fmt.Sprintf("must be at most %d characters %s; a value this long is probably "+
				"a credential passed in the wrong position", dpatMaxKidLength, describeValue(validated)),
		}
	}
	for _, r := range validated {
		alphanumeric := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
		if !alphanumeric && !strings.ContainsRune(dpatKidPunctuation, r) {
			return "", &DpatConfigError{
				Field: "kid",
				Requirement: "must contain only letters, digits and '" + dpatKidPunctuation + "' — " +
					"OrgService returns either base64url(SHA-256(public key)) or a label, and a " +
					"credential in this position is the likely cause",
			}
		}
	}
	if strings.Count(validated, ".") >= 2 {
		return "", &DpatConfigError{
			Field: "kid",
			Requirement: "must not be a JWT — two or more dots means a session token was passed where " +
				"the key id belongs",
		}
	}
	if strings.HasPrefix(validated, dpatServiceAccountSecretPrefix) {
		return "", &DpatConfigError{
			Field: "kid",
			Requirement: "must not look like a service-account secret (it starts with '" +
				dpatServiceAccountSecretPrefix + "'); the arguments are probably transposed",
		}
	}
	return validated, nil
}

// validateAssertionLifetime bounds the lifetime to OrgService's 300s ceiling.
func validateAssertionLifetime(lifetime time.Duration) (time.Duration, error) {
	if lifetime <= 0 {
		return 0, &DpatConfigError{Field: "assertionLifetime", Requirement: "must be positive"}
	}
	if lifetime > dpatMaxAssertionLifetime {
		return 0, &DpatConfigError{
			Field: "assertionLifetime",
			Requirement: fmt.Sprintf("must not exceed %s (OrgService's confirmed exp - iat ceiling)",
				dpatMaxAssertionLifetime),
		}
	}
	return lifetime, nil
}

// credentialFingerprint is a one-way, domain-separated digest of a credential,
// for mixing into a cache key.
//
// sa_secret sends no account identifier — the secret alone selects the
// principal server-side — so a key built only from a caller-supplied label
// would let two providers holding different secrets under the same label share
// one entry, and serve one principal the other's access token. Truncated to 128 bits
// and domain-separated so the value cannot be confused with a digest taken
// elsewhere.
func credentialFingerprint(credential string) string {
	sum := sha256.Sum256([]byte("edelbyte-dpat-cachekey|" + credential))
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

// dpatCacheKeyPrefix composes the provider component of a cache key: mechanism,
// endpoint, and a fingerprint of the credential that decides what gets minted.
//
// A [secret], so a cache key comes only from an unprintable credential.
//
// The credential is a required argument on purpose. Binding the entry to it was
// originally done inside one provider, which meant the other silently kept a
// key that ignored it; composing the prefix in one place makes forgetting
// impossible. Call this once per provider — CacheKeyFor runs on every request
// including cache hits, and a digest there would be pure waste.
func dpatCacheKeyPrefix(mechanism string, endpoint *url.URL, credential secret, alsoIdentifying ...string) string {
	var b strings.Builder
	b.WriteString("orgservice-")
	b.WriteString(mechanism)
	b.WriteString(":")
	b.WriteString(normalizeForCacheKey(endpoint))
	b.WriteString(":")
	b.WriteString(credential.fingerprint())
	for _, extra := range alsoIdentifying {
		b.WriteString(":")
		b.WriteString(extra)
	}
	return b.String()
}

// normalizeForCacheKey renders an endpoint as scheme://host[:port]path[?query],
// lowercasing the host and eliding a default port, so https://Host:443/t and
// https://host/t stay on one entry. The query is included because it is sent to
// the server and can select a different token.
func normalizeForCacheKey(u *url.URL) string {
	var b strings.Builder
	scheme := strings.ToLower(u.Scheme)
	b.WriteString(scheme)
	b.WriteString("://")
	b.WriteString(strings.ToLower(u.Hostname()))
	if port := u.Port(); port != "" && !isDefaultPort(scheme, port) {
		b.WriteString(":")
		b.WriteString(port)
	}
	b.WriteString(u.EscapedPath())
	if u.RawQuery != "" {
		b.WriteString("?")
		b.WriteString(u.RawQuery)
	}
	return b.String()
}

// isDefaultPort reports whether port is the scheme's default, so that
// https://host:443/t and https://host/t stay on one cache entry.
func isDefaultPort(scheme, port string) bool {
	return (scheme == "https" && port == "443") || (scheme == "http" && port == "80")
}

// scrubbedCause keeps the diagnosis and drops the text.
//
// Wrapping the original error is what a caller needs to debug a timeout or a
// TLS failure, but its message is written by net/http or a proxy and can quote
// the request it rejected, Authorization header included. The type is preserved
// for errors.As; the message is not.
func scrubbedCause(err error) error {
	return fmt.Errorf("%T (message withheld: it can quote the request)", err)
}

// safeForMessage makes a server-supplied value safe to put in a message or a
// log line: length-bounded and stripped of control characters.
func safeForMessage(value string) string {
	if len(value) > dpatMaxEchoedValue {
		value = value[:dpatMaxEchoedValue]
	}
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, value)
}

// dpatExchange performs one RFC 8693 token exchange.
//
// Both mechanisms put a Tier-1 credential in Authorization: Bearer; that header
// is what authenticates the request, and OrgService's middleware resolves it
// before the body is parsed — so omitting it gets a generic 401 with the body
// never inspected. sa_secret sends an empty body. sa_assertion adds a signed
// assertion as subjectToken, which delegates but does not authenticate.
func dpatExchange(
	ctx context.Context,
	httpClient *http.Client,
	endpoint *url.URL,
	tier1Credential secret,
	subjectToken secret,
	principal string,
	log *slog.Logger,
) (AccessToken, error) {
	body := "{}"
	if subjectToken.present() {
		// Written as a literal: the field set is closed. The value is still
		// escaped — a compact JWS is base64url and so has nothing to escape
		// today, but that invariant lives with the assertion builder while the
		// interpolation lives here.
		escaped, err := json.Marshal(subjectToken.expose())
		if err != nil {
			return AccessToken{}, &DpatError{
				Kind:   DpatTransient,
				Detail: "could not encode the subject assertion",
				Cause:  scrubbedCause(err),
			}
		}
		body = fmt.Sprintf(`{"subject_token":%s,"subject_token_type":%q}`, escaped, subjectTokenType)
	}

	log.Debug("orgservice token exchange starting",
		"endpoint", endpoint.String(), "principal", principal, "delegated", subjectToken.present())

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader([]byte(body)))
	if err != nil {
		return AccessToken{}, &DpatError{
			Kind:   DpatTransient,
			Detail: "could not build the exchange request",
			Cause:  scrubbedCause(err),
		}
	}
	// One of the two places an OrgService credential is unwrapped. expose() rather than
	// %s is the point: a "Bearer "+fmt.Sprint(tier1Credential) here would now
	// emit a fingerprint, so the header is the only construct that can carry
	// the value, and it is greppable.
	req.Header.Set("Authorization", "Bearer "+tier1Credential.expose())
	req.Header.Set("Content-Type", "application/json")

	started := time.Now()
	resp, err := httpClient.Do(req)
	if err != nil {
		cause := scrubbedCause(err)
		log.Error("orgservice token exchange could not reach orgservice",
			"endpoint", endpoint.String(), "principal", principal, "cause", cause)
		return AccessToken{}, &DpatError{
			Kind:   DpatTransient,
			Detail: "could not reach OrgService",
			Cause:  cause,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	log.Debug("orgservice token exchange responded",
		"status", resp.StatusCode, "elapsedMs", time.Since(started).Milliseconds(), "principal", principal)

	return parseExchangeResponse(resp, principal, log)
}

// parseExchangeResponse reads {access_token, token_type, expires_in}.
//
// An explicit lifetime is mandatory: no default, no inference, nothing cached.
// The absent-expiry value already means "non-expiring, managed upstream" in
// this SDK, so presenting a short-lived access token that way would tell the token
// manager to cache it forever.
func parseExchangeResponse(resp *http.Response, principal string, log *slog.Logger) (AccessToken, error) {
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return AccessToken{}, classifyFailure(resp, principal, log)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return AccessToken{}, malformedResponse("could not read the OrgService response", resp.StatusCode, principal, log, err)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(raw, &body); err != nil {
		return AccessToken{}, malformedResponse("OrgService response body was not a JSON object", resp.StatusCode, principal, log, err)
	}

	token, err := jsonString(body, "access_token")
	if err != nil || token == "" {
		return AccessToken{}, malformedResponse("OrgService response carried no usable access token", resp.StatusCode, principal, log, err)
	}

	// Presence, not parse success: a value that is present but not a JSON
	// string must be class (d), never read as "absent" and waved through as a
	// plain bearer. Only a bearer token is usable — accepting a
	// sender-constrained type would strip its binding (DPAT-21).
	if rawType, present := body["token_type"]; present {
		tokenType, err := jsonStringValue(rawType)
		if err != nil {
			return AccessToken{}, malformedResponse("OrgService returned a non-string token_type", resp.StatusCode, principal, log, err)
		}
		if !strings.EqualFold(tokenType, DefaultScheme) {
			return AccessToken{}, malformedResponse(
				fmt.Sprintf("OrgService returned token_type %q; only Bearer is usable", safeForMessage(tokenType)),
				resp.StatusCode, principal, log, nil)
		}
	}

	lifetime, err := jsonInt64(body, "expires_in")
	if err != nil {
		return AccessToken{}, malformedResponse(
			"OrgService returned no token lifetime; refusing to guess one, and refusing to present the "+
				"token as non-expiring", resp.StatusCode, principal, log, err)
	}
	if lifetime > dpatMaxLifetimeSeconds {
		return AccessToken{}, malformedResponse(
			fmt.Sprintf("OrgService returned an implausible token lifetime (%ds, ceiling %ds); refusing "+
				"to cache a credential that long", lifetime, dpatMaxLifetimeSeconds),
			resp.StatusCode, principal, log, nil)
	}

	expiresAt := time.Now().Add(time.Duration(lifetime) * time.Second)
	acquired := AccessToken{Token: token, Scheme: DefaultScheme, ExpiresAt: &expiresAt}
	// Judged by the same rule the cache and token manager use, so a token this
	// layer accepts can never read as already expired to them.
	if acquired.IsExpired(time.Now()) {
		return AccessToken{}, malformedResponse(
			fmt.Sprintf("OrgService returned a token that is already expired or expires inside the "+
				"refresh skew (lifetime %ds)", lifetime), resp.StatusCode, principal, log, nil)
	}

	log.Debug("orgservice token acquired", "principal", principal, "lifetimeSeconds", lifetime, "expiresAt", expiresAt)
	return acquired, nil
}

// classifyFailure maps a non-2xx status onto the shared error classes.
//
// 401 no valid credential or unresolvable subject token; 403 actor outside the
// subject's enterprise; 429 rate limit, with Retry-After; 5xx a mint dependency
// unavailable. 401 covers both a wrong secret and a revoked account, and every
// assertion defect.
func classifyFailure(resp *http.Response, principal string, log *slog.Logger) *DpatError {
	retryAfter := parseRetryAfter(resp)
	var err *DpatError
	switch {
	case resp.StatusCode == http.StatusTooManyRequests:
		detail := "OrgService rate-limited the exchange"
		if retryAfter != nil {
			detail += "; retry after " + retryAfter.String()
		}
		err = &DpatError{Kind: DpatTransient, Detail: detail, StatusCode: resp.StatusCode, RetryAfter: retryAfter}
	case resp.StatusCode >= 500:
		err = &DpatError{
			Kind:       DpatTransient,
			Detail:     "OrgService could not mint a token — a dependency is unavailable",
			StatusCode: resp.StatusCode,
			RetryAfter: retryAfter,
		}
	case resp.StatusCode >= 400:
		err = &DpatError{
			Kind:       DpatCredentialRejected,
			Detail:     "OrgService rejected the credential",
			StatusCode: resp.StatusCode,
		}
	default:
		err = &DpatError{Kind: DpatMalformedResponse, Detail: "unexpected OrgService status", StatusCode: resp.StatusCode}
	}
	// The response body is not logged: on success it carries the token, and an
	// error body may echo request parameters.
	log.Error("orgservice token exchange failed",
		"status", resp.StatusCode, "kind", string(err.Kind), "retryable", err.Retryable(), "principal", principal)
	return err
}

// parseRetryAfter reads Retry-After in delta-seconds. An HTTP-date form is
// ignored rather than guessed at.
func parseRetryAfter(resp *http.Response) *time.Duration {
	value := strings.TrimSpace(resp.Header.Get("Retry-After"))
	if value == "" {
		return nil
	}
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || seconds < 0 {
		return nil
	}
	d := time.Duration(seconds) * time.Second
	return &d
}

func malformedResponse(detail string, status int, principal string, log *slog.Logger, cause error) *DpatError {
	log.Error("orgservice token response unusable", "status", status, "principal", principal, "detail", detail)
	e := &DpatError{Kind: DpatMalformedResponse, Detail: detail, StatusCode: status}
	if cause != nil {
		e.Cause = scrubbedCause(cause)
	}
	return e
}

func jsonString(body map[string]json.RawMessage, field string) (string, error) {
	raw, ok := body[field]
	if !ok {
		return "", fmt.Errorf("field %s absent", field)
	}
	return jsonStringValue(raw)
}

func jsonStringValue(raw json.RawMessage) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", err
	}
	return s, nil
}

func jsonInt64(body map[string]json.RawMessage, field string) (int64, error) {
	raw, ok := body[field]
	if !ok {
		return 0, fmt.Errorf("field %s absent", field)
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, err
	}
	return n.Int64()
}

// --- Ed25519 assertion ---

// dpatAlgID is the JWS alg header value (RFC 8037). Ed25519 is not a choice:
// OrgService registers service-account keys as Ed25519 only and signs the
// access tokens it issues with alg EdDSA.
const dpatAlgID = "EdDSA"

// assertionSigningInput returns base64url(header) + "." + base64url(claims) —
// the exact bytes a signer signs.
//
// The output is byte-identical for identical inputs, checked against
// conformance/fixtures/auth/dpat_assertion_signing_input.json. Both JSON
// documents are written as literals because field order, separators and
// the absence of whitespace are load-bearing, and no serializer guarantees
// them.
func assertionSigningInput(kid, serviceAccountID, audience string, issuedAt, expiry time.Time, uniqueID string) string {
	header := fmt.Sprintf(`{"alg":%q,"kid":%s}`, dpatAlgID, jsonQuote(kid))
	subject := jsonQuote(serviceAccountID)
	claims := fmt.Sprintf(
		`{"iss":%s,"sub":%s,"aud":%s,"iat":%d,"exp":%d,"jti":%s}`,
		subject, subject, jsonQuote(audience), issuedAt.Unix(), expiry.Unix(), jsonQuote(uniqueID),
	)
	return base64.RawURLEncoding.EncodeToString([]byte(header)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(claims))
}

// jsonQuote renders a Go string as a JSON string literal, escaping included.
// The audience and ids are caller-supplied, so an unescaped quote could break
// out of a claim and forge a second one.
func jsonQuote(value string) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		// json.Marshal of a string cannot fail; fall back rather than panic.
		return `""`
	}
	return string(encoded)
}

// compactAssertion returns signingInput + "." + base64url(signature).
func compactAssertion(signingInput string, signature []byte) string {
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(signature)
}

// parsePKCS8Ed25519 parses a PKCS#8 PEM Ed25519 private key.
//
// Callers do this at construction so a bad key fails there rather than at first
// use; failures name only the field, never the material.
func parsePKCS8Ed25519(privateKeyPEM string) (ed25519.PrivateKey, error) {
	if strings.TrimSpace(privateKeyPEM) == "" {
		return nil, &DpatConfigError{Field: "privateKeyPEM", Requirement: "must not be blank"}
	}
	block, _ := pem.Decode([]byte(privateKeyPEM))
	if block == nil {
		return nil, &DpatConfigError{Field: "privateKeyPEM", Requirement: "is not valid PEM-encoded PKCS#8"}
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, &DpatConfigError{Field: "privateKeyPEM", Requirement: "is not a usable PKCS#8 private key"}
	}
	key, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return nil, &DpatConfigError{
			Field:       "privateKeyPEM",
			Requirement: "must be an Ed25519 key — OrgService registers no other key type",
		}
	}
	return key, nil
}

// AsDpatError reports whether err is a classified OrgService token failure, and returns it.
// Callers branch on Kind, never on message text.
func AsDpatError(err error) (*DpatError, bool) {
	var target *DpatError
	if errors.As(err, &target) {
		return target, true
	}
	return nil, false
}

// newDpatSecret wraps value after OrgService's shape check, shared so no
// provider accepts what another refuses. A trailing newline (a secret read from
// a file) would otherwise reach an Authorization header, whose rejection quotes it.
func newDpatSecret(value, field string) (secret, error) {
	validated, err := requireOpaqueValue(value, field)
	if err != nil {
		return secret{}, err
	}
	return secretOf(validated, field), nil
}
