package wire

import (
	"context"
	"encoding/json"
	"fmt"
)

// BearerAuth carries a token for the Authorization header.
//
// Scheme is the Authorization scheme Token is sent under, for example "Edelbyte-AwsIam";
// empty means "Bearer", so a source written before the field existed keeps working.
type BearerAuth struct {
	Token  string
	Scheme string
}

// defaultAuthScheme is the Authorization scheme used when BearerAuth.Scheme is empty.
const defaultAuthScheme = "Bearer"

// String deliberately omits Token. Without it fmt's %v and %+v — and slog,
// log.Printf, anything reaching for them — print the bearer token verbatim,
// including out of a caller's own struct, because Token is exported.
//
// auth.AccessToken does the same.
func (s BearerAuth) String() string {
	scheme := s.Scheme
	if scheme == "" {
		scheme = defaultAuthScheme
	}

	return fmt.Sprintf("BearerAuth{Scheme: %s, TokenLen: %d}", scheme, len(s.Token))
}

// GoString covers %#v, which ignores String.
func (s BearerAuth) GoString() string { return s.String() }

// MarshalJSON covers a caller serialising a struct that holds this — a cache, a
// debug endpoint, a crash report. encoding/json ignores String.
//
// Emits the redacted string, not a token-less object, so Marshal/Unmarshal fails
// loudly instead of yielding an empty credential.
func (s BearerAuth) MarshalJSON() ([]byte, error) { return json.Marshal(s.String()) }

// SecuritySource supplies credentials for outgoing requests.
type SecuritySource interface {
	// BearerAuth returns the bearer credentials for a request.
	BearerAuth(ctx context.Context) (BearerAuth, error)
}
