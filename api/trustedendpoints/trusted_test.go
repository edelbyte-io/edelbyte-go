package trustedendpoints

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// With the default policy, loopback and Edelbyte Service suffixes are
// trusted without configuration.
func TestDefaultTrust_LoopbackAndEdelbyte(t *testing.T) {
	te := New()
	for _, u := range []string{
		"http://localhost:8080",
		"http://127.0.0.1:9000",
		"http://127.5.6.7",
		"http://[::1]:8080",
		"https://mycluster.edelbyte.cloud",
		"https://x.edelbyte-dev.cloud",
		"https://foo.edelbyte.dev",
		"https://x.edelbyte.cloud.", // trailing-dot FQDN
	} {
		if !te.IsTrusted(u) {
			t.Errorf("expected trusted: %s", u)
		}
		if err := te.Validate(u); err != nil {
			t.Errorf("Validate(%s) = %v, want nil", u, err)
		}
	}
}

// Any other host (incl. .edelbyte.io and an unparseable value) is rejected
// with the typed error and fails closed.
func TestDefaultTrust_RejectsOthers(t *testing.T) {
	te := New()
	for _, u := range []string{
		"https://evil.example.com",
		"https://mycluster.edelbyte.io", // .io is the public/site domain, not data-plane
		"https://api.edelbyte.com",      // not an Edelbyte-owned domain
		"https://x.example.net",
		"https://notedelbyte.cloud", // suffix must be dot-anchored
		"https://fake-edelbyte.cloud.evil.com",
		"://bad url",
		"",
	} {
		if te.IsTrusted(u) {
			t.Errorf("expected untrusted: %q", u)
		}
		err := te.Validate(u)
		if err == nil {
			t.Errorf("Validate(%q) = nil, want error", u)
			continue
		}
		var uee *UntrustedEndpointError
		if !errors.As(err, &uee) {
			t.Errorf("Validate(%q) = %T, want *UntrustedEndpointError", u, err)
		}
	}
}

// A URL Validate cannot parse is quoted in the error only when it embeds no credentials.
func TestValidate_UnparsedURLHidesUserinfo(t *testing.T) {
	te := New()
	for _, u := range []string{
		"https://alice:PWLEAK@/edelbyte",
		"https://alice:PW LEAK@x.edelbyte.cloud",
		"https:/alice:PWLEAK@x.edelbyte.cloud",
		"https:\\/alice:PWLEAK@x.edelbyte.cloud",
		"https:\t//alice:PWLEAK@x.edelbyte.cloud",
		"https://alice:PWLEAK@[::1",
		"https://alice:PW#LEAK@x.edelbyte.cloud",
		"https://alice:123/PWLEAK@x.edelbyte.cloud",
		"http://alice:PWLEAK@evil.example.com",
	} {
		err := te.Validate(u)
		if err == nil {
			t.Fatalf("Validate(%q) = nil, want error", u)
		}
		if text := fmt.Sprintf("%v %#v", err, err); strings.Contains(text, "alice") || strings.Contains(text, "PW") {
			t.Errorf("Validate(%q) shows the credentials: %s", u, text)
		}
	}
	if err := te.Validate("://bad url"); err == nil || !strings.Contains(err.Error(), `"://bad url"`) {
		t.Errorf("a URL without credentials should be quoted: %v", err)
	}
}

// addTrustedHosts widens with a suffix rule and an exact rule, without disabling the built-ins.
func TestAddTrustedHosts_Widens(t *testing.T) {
	te := New()
	if te.IsTrusted("https://x.example.net") {
		t.Fatal("precondition: the suffix should start untrusted")
	}
	te.AddTrustedHosts([]MatchRule{{Suffix: ".example.net"}}, false)
	if !te.IsTrusted("https://x.example.net") {
		t.Error("suffix rule should widen trust")
	}
	te.AddTrustedHosts([]MatchRule{{Suffix: "fixed.example.org", Exact: true}}, false)
	if !te.IsTrusted("https://fixed.example.org") {
		t.Error("exact rule should trust the exact host")
	}
	if te.IsTrusted("https://sub.fixed.example.org") {
		t.Error("exact rule must not match a subdomain")
	}
	if !te.IsTrusted("http://localhost") || !te.IsTrusted("https://x.edelbyte.cloud") {
		t.Error("built-in loopback + Edelbyte trust must always remain")
	}
}

// Registered rules only widen: replace drops prior additional rules but the
// built-ins still stand.
func TestAddTrustedHosts_ReplaceKeepsBuiltins(t *testing.T) {
	te := New()
	te.AddTrustedHosts([]MatchRule{{Suffix: ".a.example"}}, false)
	te.AddTrustedHosts([]MatchRule{{Suffix: ".b.example"}}, true)
	if te.IsTrusted("https://x.a.example") {
		t.Error("replace should drop the prior additional rule")
	}
	if !te.IsTrusted("https://x.b.example") {
		t.Error("replace should keep the new rule")
	}
	if !te.IsTrusted("http://localhost") {
		t.Error("built-ins must survive replace")
	}
}

// An empty suffix must match nothing (strings.HasSuffix(host, "") is always true).
func TestEmptySuffix_MatchesNothing(t *testing.T) {
	te := New()
	te.AddTrustedHosts([]MatchRule{{Suffix: ""}}, false)
	if te.IsTrusted("https://evil.example.com") {
		t.Error("an empty suffix must not silently trust every host")
	}
}

func TestOverride_Widens(t *testing.T) {
	te := New()
	te.SetOverride(func(h string) bool { return h == "override.example.net" })
	if !te.IsTrusted("https://override.example.net") {
		t.Error("override predicate should grant trust")
	}
	if te.IsTrusted("https://other.example.net") {
		t.Error("override predicate should not trust other hosts")
	}
	if !te.IsTrusted("http://localhost") {
		t.Error("override must not disable the built-ins")
	}
}

// trustAll disables the check; reset restores the fail-closed default.
func TestTrustAllAndReset(t *testing.T) {
	te := New()
	te.SetTrustAll(true)
	if !te.IsTrusted("https://evil.example.com") {
		t.Error("trustAll should trust every host")
	}
	if err := te.Validate("https://evil.example.com"); err != nil {
		t.Errorf("Validate under trustAll = %v, want nil", err)
	}
	te.Reset()
	if te.IsTrusted("https://evil.example.com") {
		t.Error("reset should restore fail-closed default")
	}
}

// http would send the token unencrypted: only loopback and trustAll may use it.
func TestPlaintextRefusedExceptLoopback(t *testing.T) {
	te := New()
	te.AddTrustedHosts([]MatchRule{{Suffix: "example.com"}}, false)
	te.SetOverride(func(host string) bool { return host == "override.example.org" })

	for _, u := range []string{
		"http://mycluster.edelbyte.cloud",
		"http://a.example.com",
		"http://override.example.org",
		"ftp://mycluster.edelbyte.cloud",
	} {
		if te.IsTrusted(u) {
			t.Errorf("expected untrusted: %s", u)
		}
		var uee *UntrustedEndpointError
		if err := te.Validate(u); !errors.As(err, &uee) || !strings.Contains(err.Error(), "https") {
			t.Errorf("Validate(%s) = %v, want an error that says to use https", u, err)
		}
	}

	te.SetTrustAll(true)
	if !te.IsTrusted("http://mycluster.edelbyte.cloud") {
		t.Error("trustAll must still allow http")
	}
}

// "example.com" trusts the domain and its subdomains, never a look-alike.
func TestSuffixRuleMatchesDomainOnly(t *testing.T) {
	te := New()
	te.AddTrustedHosts([]MatchRule{{Suffix: "example.com"}}, false)

	for _, u := range []string{"https://example.com", "https://a.example.com"} {
		if !te.IsTrusted(u) {
			t.Errorf("expected trusted: %s", u)
		}
	}
	if te.IsTrusted("https://evilexample.com") {
		t.Error("expected untrusted: https://evilexample.com")
	}
}
