package auth

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// The rendering sweep for AccessToken.
//
// Every verb and serializer, not only the idiomatic one: String() covers %v and
// %+v, but not %#v or json.Marshal.

const renderingCanary = "CANARY_ACCESS_TOKEN_00000001"

// tokenWrapper is where the %#v leak bit: a caller's own struct, which fmt
// walks into because Token is exported.
type tokenWrapper struct {
	Tok   AccessToken
	Label string
}

// renderers is every rendering surface the language offers.
//
// Three mechanisms, listed together because closing one and not the others is
// the bug: String() serves %v %+v %s %q %x %X, GoString() serves %#v,
// MarshalJSON() serves json.Marshal and the slog JSON handler.
//
// needle is the canary as that verb encodes it. %x/%X hex-encode a string
// field, so a substring check reports clean on output that IS the token in
// base 16 — a detector weaker than the verb it sweeps is no sweep.
var renderers = []struct {
	name   string
	needle string
	render func(any) string
}{
	{"%v", renderingCanary, func(v any) string { return fmt.Sprintf("%v", v) }},
	{"%+v", renderingCanary, func(v any) string { return fmt.Sprintf("%+v", v) }},
	{"%s", renderingCanary, func(v any) string { return fmt.Sprintf("%s", v) }},
	{"%q", renderingCanary, func(v any) string { return fmt.Sprintf("%q", v) }},
	{"%x", hex.EncodeToString([]byte(renderingCanary)), func(v any) string { return fmt.Sprintf("%x", v) }},
	{"%X", strings.ToUpper(hex.EncodeToString([]byte(renderingCanary))), func(v any) string { return fmt.Sprintf("%X", v) }},
	{"%#v", renderingCanary, func(v any) string { return fmt.Sprintf("%#v", v) }},
	{"print", renderingCanary, func(v any) string { return fmt.Sprint(v) }},
	{"json.Marshal", renderingCanary, func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			return "marshal error: " + err.Error()
		}
		return string(b)
	}},
	{"slog text", renderingCanary, func(v any) string { return renderViaSlog(v, false) }},
	{"slog json", renderingCanary, func(v any) string { return renderViaSlog(v, true) }},
}

// renderViaSlog captures the log output at Debug. Text routes through
// fmt, JSON through encoding/json, covering both mechanisms.
func renderViaSlog(v any, asJSON bool) string {
	var buf bytes.Buffer
	opts := &slog.HandlerOptions{Level: slog.LevelDebug}
	var h slog.Handler
	if asJSON {
		h = slog.NewJSONHandler(&buf, opts)
	} else {
		h = slog.NewTextHandler(&buf, opts)
	}
	slog.New(h).Debug("token acquired", "token", v)
	return buf.String()
}

// renderingSubjects: bare, behind a pointer, and nested in a caller's types.
func renderingSubjects(t *testing.T) []struct {
	name  string
	value any
} {
	t.Helper()
	expiry := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
	tok := AccessToken{Token: renderingCanary, Scheme: DefaultScheme, ExpiresAt: &expiry}
	noExpiry := AccessToken{Token: renderingCanary}
	return []struct {
		name  string
		value any
	}{
		{"AccessToken", tok},
		{"*AccessToken", &tok},
		{"AccessToken without expiry", noExpiry},
		{"nested in a caller struct", tokenWrapper{Tok: tok, Label: "cached"}},
		{"nested behind a pointer", &tokenWrapper{Tok: tok, Label: "cached"}},
		{"in a slice", []AccessToken{tok}},
		{"in a map", map[string]AccessToken{"primary": tok}},
	}
}

func TestRenderingAnAccessTokenCannotEmitTheToken(t *testing.T) {
	for _, subject := range renderingSubjects(t) {
		for _, r := range renderers {
			t.Run(subject.name+"/"+r.name, func(t *testing.T) {
				out := r.render(subject.value)
				if strings.Contains(out, r.needle) {
					t.Fatalf("%s rendered the token under %s: %s", subject.name, r.name, out)
				}
			})
		}
	}
}

// A redaction that emits nothing is useless on call: the operator still has to
// tell two tokens apart and see whether one had an expiry.
func TestAccessTokenRenderingCarriesEnoughToCorrelate(t *testing.T) {
	expiry := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
	tok := AccessToken{Token: renderingCanary, Scheme: "Edelbyte-AwsIam", ExpiresAt: &expiry}

	for _, r := range []string{"%v", "%+v", "%#v"} {
		out := fmt.Sprintf(r, tok)
		for _, want := range []string{"Edelbyte-AwsIam", "2026-09-09T12:00:00Z", fmt.Sprintf("TokenLen: %d", len(renderingCanary))} {
			if !strings.Contains(out, want) {
				t.Errorf("%s rendering %q lost %q", r, out, want)
			}
		}
	}

	// Empty Scheme renders as the scheme actually sent, else two providers look
	// identical in a log.
	if out := (AccessToken{Token: "x"}).String(); !strings.Contains(out, DefaultScheme) {
		t.Errorf("empty Scheme did not render as %s: %s", DefaultScheme, out)
	}
	if out := (AccessToken{Token: "x"}).String(); !strings.Contains(out, "ExpiresAt: none") {
		t.Errorf("nil ExpiresAt did not render as none: %s", out)
	}
}

// Why MarshalJSON emits a string, not a token-less object: the round-trip fails
// loudly instead of yielding a token-less AccessToken a caller would then send
// as an empty Authorization header.
func TestAccessTokenJSONDoesNotRoundTrip(t *testing.T) {
	b, err := json.Marshal(AccessToken{Token: renderingCanary})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back AccessToken
	if err := json.Unmarshal(b, &back); err == nil {
		t.Fatalf("unmarshal accepted %s, which would silently yield an empty token", b)
	}
}

// The one surface this fix does not close, recorded so it cannot change
// silently. fmt consults Stringer for %v %s %q %x %X and GoStringer for %#v
// only, so a numeric verb falls through to badVerb and prints the field:
// %!d(string=<the token>).
//
// Accepted: go vet rejects the literal form, and closing it needs the [secret]
// closure, which unexports Token and breaks the transport.
func TestAccessTokenBadVerbResidualIsKnown(t *testing.T) {
	// Hidden from vet so the runtime behaviour behind its guard is observable.
	// staticcheck resolves the concatenation anyway, hence the nolint: the bad
	// verb IS the surface under test.
	badVerb := "%" + "d"
	out := fmt.Sprintf(badVerb, AccessToken{Token: renderingCanary}) //nolint:staticcheck // SA5009
	if !strings.Contains(out, renderingCanary) {
		t.Fatalf("the %%d residual is closed — AccessToken may now hold the token "+
			"out of fmt's reach entirely. Delete this test and the residual note on "+
			"GoString/MarshalJSON. Got: %s", out)
	}
	if !strings.Contains(out, "%!d(string=") {
		t.Errorf("expected fmt's badVerb path, got: %s", out)
	}
}

// The self-test credentialContainment.mustBePinnedBy.selfTest requires: a sweep
// that cannot fail reports green while the invariant rots, which is how that leak
// survived review.
func TestTheAccessTokenSweepDetectsAPlantedToken(t *testing.T) {
	// AccessToken's shape, none of its methods.
	type leakyToken struct {
		Token     string
		Scheme    string
		ExpiresAt *time.Time
	}
	type leakyWrapper struct {
		Tok   leakyToken
		Label string
	}
	planted := leakyWrapper{Tok: leakyToken{Token: renderingCanary, Scheme: DefaultScheme}, Label: "cached"}

	var missed []string
	for _, r := range renderers {
		if !strings.Contains(r.render(planted), r.needle) {
			missed = append(missed, r.name)
		}
	}
	if len(missed) != 0 {
		t.Fatalf("these renderers did not see a token planted in plain sight, so they "+
			"cannot pin the real type either: %v", missed)
	}

	// Each mechanism alone, so a String()-only sweep could not pass here.
	byVerb := map[string]string{
		"%v":           fmt.Sprintf("%v", leakyToken{Token: renderingCanary}),
		"%#v":          fmt.Sprintf("%#v", leakyToken{Token: renderingCanary}),
		"json.Marshal": mustMarshal(t, leakyToken{Token: renderingCanary}),
	}
	for verb, out := range byVerb {
		if !strings.Contains(out, renderingCanary) {
			t.Errorf("%s did not surface an unredacted token: %s", verb, out)
		}
	}
}

func mustMarshal(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(b)
}
