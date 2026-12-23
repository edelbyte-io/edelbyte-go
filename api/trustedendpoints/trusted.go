// Package trustedendpoints validates the target host before the SDK attaches a
// bearer token to a request.
//
// The transport would otherwise send the user's access token to whatever cluster
// URL it is handed. A misconfigured cluster string, a copied-wrong hostname, or a
// hostile value would leak the token to an arbitrary host. This package fails
// closed: by default only loopback and the Edelbyte Service suffixes are trusted,
// and building a client for any other host returns an *UntrustedEndpointError
// before a token is ever acquired.
//
// The default set is deliberately narrow and engine-bounded:
// it covers the SDK's own backend only. A consumer that also talks to another
// backend registers its own rules with AddTrustedHosts or SetOverride.
// SetTrustAll disables the check for local/dev.
//
// Note: no .edelbyte.io host is a data-plane target (that is the public/site
// domain), so it is intentionally not trusted; user clusters are
// <cluster>.<sub-domain>.edelbyte.cloud. Nor is .edelbyte.com: Edelbyte does
// not own that domain.
package trustedendpoints

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"sync"

	"go.edelbyte.io/sdk/api/failure"
)

// MatchRule is a host-matching rule. A candidate host matches Suffix or a
// subdomain of it ("example.com" matches "a.example.com", never
// "evilexample.com"); a leading dot matches subdomains only. With Exact set, the
// candidate must equal Suffix verbatim (a fixed hostname, no left-hand label).
type MatchRule struct {
	Suffix string
	Exact  bool
}

// defaultTrustedSuffixes are the Edelbyte Service data-plane suffixes trusted
// without configuration (loopback is handled separately).
var defaultTrustedSuffixes = []string{
	".edelbyte.dev",
	".edelbyte.cloud",
	".edelbyte-dev.cloud",
}

// httpsScheme is the only scheme a non-loopback host may use.
const httpsScheme = "https"

// loopbackIPv4 matches any 127.x.y.z address (127.0.0.0/8).
var loopbackIPv4 = regexp.MustCompile(`^127(?:\.\d{1,3}){3}$`)

// isLoopback reports whether host is a loopback address (localhost, 127.0.0.0/8, ::1).
func isLoopback(host string) bool {
	h := strings.ToLower(host)
	switch h {
	case "localhost", "127.0.0.1", "::1", "[::1]":
		return true
	}
	return loopbackIPv4.MatchString(h)
}

// hostOf extracts the lower-cased hostname from a URL. A single trailing dot
// (absolute FQDN form, e.g. "x.edelbyte.cloud.") is stripped so it matches the
// same rules. Returns ("", false) for an unparseable value or one without a host
// so trust fails closed, rather than suffix-matching a raw malformed input.
func hostOf(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", false
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "", false
	}
	return strings.TrimSuffix(host, "."), true
}

// UntrustedEndpointError is returned when a client is pointed at a host outside
// the trusted set, or at a trusted host over plaintext http.
type UntrustedEndpointError struct {
	// Host is the rejected host, or the raw URL when it could not be parsed. Neither is shown
	// when the URL has an "@".
	Host string

	// plaintext marks a trusted host refused only for its http scheme.
	plaintext bool
}

func (e *UntrustedEndpointError) Error() string {
	if e.plaintext {
		return fmt.Sprintf(
			"edelbyte: refusing plaintext http to %q: the bearer token would be sent unencrypted. "+
				"Use https (http is allowed only for loopback), or SetTrustAll(true) for local/dev.",
			e.Host,
		)
	}
	return fmt.Sprintf(
		"edelbyte: refusing to connect to untrusted host %q: the bearer token must not be sent there. "+
			"Only loopback and Edelbyte Service endpoints are trusted by default. Register additional hosts "+
			"with (*TrustedEndpoints).AddTrustedHosts, install an override with SetOverride, or SetTrustAll(true) "+
			"for local/dev.",
		e.Host,
	)
}

// Permanent is true: only a change of host or trust settings fixes it.
func (e *UntrustedEndpointError) Permanent() bool { return true }

// Origin is failure.Client: nothing was sent.
func (e *UntrustedEndpointError) Origin() failure.Origin { return failure.Client }

// ErrorCode is "": the engine was never asked.
func (e *UntrustedEndpointError) ErrorCode() string { return "" }

// HTTPStatus is 0: no answer.
func (e *UntrustedEndpointError) HTTPStatus() int { return 0 }

// ClientRequestID is "": no request was made.
func (e *UntrustedEndpointError) ClientRequestID() string { return "" }

var _ failure.Error = (*UntrustedEndpointError)(nil)

// TrustedEndpoints is a fail-closed allow-list of hosts the SDK may send a bearer
// token to. A host is trusted if ANY of these hold, checked in order:
//  1. trustAll is on,
//  2. it is loopback,
//  3. over https, it ends with a built-in Edelbyte Service suffix,
//  4. over https, it matches an additional rule registered via AddTrustedHosts,
//  5. over https, an override predicate returns true.
//
// The built-in loopback + Edelbyte trust is always in effect; additional rules
// and the override only ever widen the set, never narrow it. All methods are safe
// for concurrent use.
type TrustedEndpoints struct {
	mu         sync.RWMutex
	additional []MatchRule
	override   func(host string) bool
	trustAll   bool
}

// New returns a TrustedEndpoints with only the built-in defaults.
func New() *TrustedEndpoints { return &TrustedEndpoints{} }

// Default is the process-wide policy used by every client unless a per-client
// trust-all is set. A consumer customizes it once at startup
// (Default.AddTrustedHosts(...), Default.SetTrustAll(true), ...) before building
// clients.
var Default = New()

// SetTrustAll enables or disables trusting every host (disabling the check). Off
// by default; local/dev only.
func (t *TrustedEndpoints) SetTrustAll(v bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.trustAll = v
}

// AddTrustedHosts registers additional trusted hosts. By default they extend the
// built-in loopback + Edelbyte suffix set; pass replace = true to drop previously
// registered additional rules first (the built-ins always stand).
func (t *TrustedEndpoints) AddTrustedHosts(rules []MatchRule, replace bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if replace {
		t.additional = append([]MatchRule(nil), rules...)
		return
	}
	t.additional = append(t.additional, rules...)
}

// SetOverride installs a predicate that grants trust to hosts the suffix rules do
// not cover (for a consumer whose backend needs arbitrary logic, such as a
// long list of well-known hosts). It can only widen trust; loopback and the built-in suffixes
// are always trusted regardless. Pass nil to remove it.
func (t *TrustedEndpoints) SetOverride(predicate func(host string) bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.override = predicate
}

// Reset clears additional rules, any override, and trustAll (restores the
// built-in defaults). Intended mainly for tests.
func (t *TrustedEndpoints) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.additional = nil
	t.override = nil
	t.trustAll = false
}

// IsTrusted reports whether rawURL's host is trusted under the current policy.
func (t *TrustedEndpoints) IsTrusted(rawURL string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.trustAll {
		return true
	}
	host, ok := hostOf(rawURL)
	if !ok {
		return false // unparseable or host-less: fail closed
	}
	if isLoopback(host) {
		return true
	}

	// Plaintext would send the token unencrypted; only loopback may use it.
	return isHTTPS(rawURL) && t.trustedHost(host)
}

// trustedHost reports whether host matches a built-in suffix, a rule or the
// override. The caller holds t.mu.
func (t *TrustedEndpoints) trustedHost(host string) bool {
	for _, s := range defaultTrustedSuffixes {
		if strings.HasSuffix(host, s) {
			return true
		}
	}
	for _, r := range t.additional {
		suffix := strings.ToLower(r.Suffix)
		// An empty suffix must match nothing: strings.HasSuffix(host, "") is true,
		// which would otherwise silently trust every host.
		if suffix == "" {
			continue
		}
		if r.Exact {
			if host == suffix {
				return true
			}
		} else if matchesSuffix(host, suffix) {
			return true
		}
	}
	if t.override != nil {
		return t.override(host)
	}
	return false
}

// Validate returns an *UntrustedEndpointError if rawURL's host is not trusted.
// Called on connect, before any token is acquired, so a misconfigured or hostile
// cluster string never receives the bearer token.
func (t *TrustedEndpoints) Validate(rawURL string) error {
	if t.IsTrusted(rawURL) {
		return nil
	}
	// The message quotes Host. With an "@" in the URL, even the parsed host may be part of the
	// userinfo: "https://alice:123/pw@host" parses as host "alice".
	const hidden = "(not shown: the URL may embed credentials)"
	host, ok := hostOf(rawURL)
	if !ok {
		if strings.Contains(rawURL, "@") {
			rawURL = hidden
		}
		return &UntrustedEndpointError{Host: rawURL}
	}

	t.mu.RLock()
	defer t.mu.RUnlock()
	plaintext := t.trustedHost(host)
	if strings.Contains(rawURL, "@") {
		host = hidden
	}
	return &UntrustedEndpointError{Host: host, plaintext: plaintext}
}

// isHTTPS reports whether rawURL uses https.
func isHTTPS(rawURL string) bool {
	u, err := url.Parse(rawURL)
	return err == nil && strings.EqualFold(u.Scheme, httpsScheme)
}

// matchesSuffix: "example.com" is the domain and its subdomains, never
// "evilexample.com"; ".example.com" keeps matching subdomains only.
func matchesSuffix(host, suffix string) bool {
	if strings.HasPrefix(suffix, ".") {
		return strings.HasSuffix(host, suffix)
	}
	return host == suffix || strings.HasSuffix(host, "."+suffix)
}
