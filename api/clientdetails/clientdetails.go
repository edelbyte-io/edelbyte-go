// Package clientdetails holds the identifiers (app, user) that every SDK client sends as x-ms-app and x-ms-user,
// next to the SDK's own x-ms-client-version and User-Agent. The query and ingest clients re-export ClientDetails as an alias.
package clientdetails

import (
	"net/http"
	"strings"

	"go.edelbyte.io/sdk/internal/transport"
)

const (
	sdkName = "Edelbyte.Go.Client"
	// none is the user value that means no user, as in the other SDKs.
	none = "[none]"
)

// ClientDetails carries the identifiers sent on every request in the x-ms-app and x-ms-user headers. Both are
// optional and sent only when set: the SDK reads neither the process name nor the OS user.
type ClientDetails struct {
	// App sets x-ms-app. When empty, no app header is sent.
	App string
	// User sets x-ms-user. When empty, or "[none]", no user header is sent.
	User string
	// Version is appended to the SDK identifier (e.g. "Edelbyte.Go.Client|myapp:1.2.3").
	// Not sent as a header; available through EffectiveVersion.
	Version string
}

// EffectiveApp returns App, which is empty when the caller set none.
func (cd ClientDetails) EffectiveApp() string {
	return cd.App
}

// Apply sets the headers a request carries about its caller: x-ms-app and x-ms-user when set, and always
// x-ms-client-version and User-Agent. Values are reduced to printable ASCII.
func (cd ClientDetails) Apply(h http.Header) {
	if app := headerSafe(cd.App); app != "" {
		h.Set("x-ms-app", app)
	}
	if user := headerSafe(cd.User); user != "" && user != none {
		h.Set("x-ms-user", user)
	}
	h.Set("x-ms-client-version", transport.ClientVersion())
	h.Set("User-Agent", transport.UserAgent())
}

// EffectiveVersion returns the SDK name, optionally suffixed with a caller-supplied version.
func (cd ClientDetails) EffectiveVersion() string {
	if cd.Version != "" {
		return sdkName + "|" + cd.Version
	}
	return sdkName
}

// headerSafe replaces every character outside printable ASCII (space to '~') with an underscore, so a value never
// fails a request and never carries a line break.
func headerSafe(s string) string {
	return strings.Map(func(r rune) rune {
		if r < ' ' || r > '~' {
			return '_'
		}
		return r
	}, s)
}
