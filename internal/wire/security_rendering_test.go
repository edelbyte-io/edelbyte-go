package wire

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

// The rendering sweep for BearerAuth, the transport-layer counterpart of
// auth.AccessToken's sweep in auth/access_token_rendering_test.go.
//
// Every verb and serializer, not only the idiomatic one.

const renderingCanary = "CANARY_BEARER_TOKEN_00000001"

// authWrapper is where the leak bit hardest: fmt walks a caller's struct
// because Token is exported.
type authWrapper struct {
	Auth  BearerAuth
	Label string
}

// needle is the canary as that verb encodes it — %x/%X hex-encode a string
// field, so a plain substring check reports clean on output that IS the token.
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

// renderViaSlog captures the log output at Debug. Text routes through fmt, JSON
// through encoding/json, covering both mechanisms.
func renderViaSlog(v any, asJSON bool) string {
	var buf bytes.Buffer
	opts := &slog.HandlerOptions{Level: slog.LevelDebug}
	var h slog.Handler
	if asJSON {
		h = slog.NewJSONHandler(&buf, opts)
	} else {
		h = slog.NewTextHandler(&buf, opts)
	}
	slog.New(h).Debug("security source resolved", "auth", v)
	return buf.String()
}

func renderingSubjects() []struct {
	name  string
	value any
} {
	auth := BearerAuth{Token: renderingCanary, Scheme: "Edelbyte-AwsIam"}
	return []struct {
		name  string
		value any
	}{
		{"BearerAuth", auth},
		{"*BearerAuth", &auth},
		{"nested in a caller struct", authWrapper{Auth: auth, Label: "query"}},
		{"nested behind a pointer", &authWrapper{Auth: auth, Label: "query"}},
		{"in a slice", []BearerAuth{auth}},
		{"in a map", map[string]BearerAuth{"query": auth}},
	}
}

func TestRenderingBearerAuthCannotEmitTheToken(t *testing.T) {
	for _, subject := range renderingSubjects() {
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
// tell two credentials apart and see which scheme one went out under.
func TestBearerAuthRenderingCarriesEnoughToCorrelate(t *testing.T) {
	auth := BearerAuth{Token: renderingCanary, Scheme: "Edelbyte-AwsIam"}
	for _, verb := range []string{"%v", "%+v", "%#v"} {
		out := fmt.Sprintf(verb, auth)
		for _, want := range []string{"Edelbyte-AwsIam", fmt.Sprintf("TokenLen: %d", len(renderingCanary))} {
			if !strings.Contains(out, want) {
				t.Errorf("%s rendering %q lost %q", verb, out, want)
			}
		}
	}

	// Empty Scheme renders as the scheme actually sent, else two credentials
	// look identical in a log.
	if out := (BearerAuth{Token: "x"}).String(); !strings.Contains(out, defaultAuthScheme) {
		t.Errorf("empty Scheme did not render as %s: %s", defaultAuthScheme, out)
	}
}

// Same reasoning as auth.AccessToken: a string, not a token-less object, so a
// round-trip fails loudly instead of yielding an empty credential.
func TestBearerAuthJSONDoesNotRoundTrip(t *testing.T) {
	b, err := json.Marshal(BearerAuth{Token: renderingCanary})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back BearerAuth
	if err := json.Unmarshal(b, &back); err == nil {
		t.Fatalf("unmarshal accepted %s, which would silently yield an empty token", b)
	}
}

// Required by credentialContainment.mustBePinnedBy.selfTest: a sweep that
// cannot fail reports green while the invariant rots.
func TestTheBearerAuthSweepDetectsAPlantedToken(t *testing.T) {
	type leakyAuth struct {
		Token  string
		Scheme string
	}
	type leakyWrapper struct {
		Auth  leakyAuth
		Label string
	}
	planted := leakyWrapper{Auth: leakyAuth{Token: renderingCanary, Scheme: "Bearer"}, Label: "query"}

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
}
