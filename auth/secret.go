package auth

import "fmt"

// secret holds a credential that no fmt verb, slog handler or json.Marshal can
// print: the OrgService, OIDC, AWS IAM and static credentials.
//
// A func field, not a string: fmt ignores String and GoString on unexported
// fields, so a string nested in a provider printed under %#v. A func prints as
// an address. A struct, not `type secret string`, so string(s) cannot unwrap it.
type secret struct {
	reveal func() string // nil: no credential
	label  string
	length int // outside the closure, so String never unwraps
}

// secretOf wraps value unchecked, for providers that accept any credential.
func secretOf(value, field string) secret {
	return secret{reveal: func() string { return value }, label: field, length: len(value)}
}

// expose returns the credential. Named to stand out in review and grep.
func (s secret) expose() string {
	if s.reveal == nil {
		return ""
	}
	return s.reveal()
}

// present reports whether a credential was given; sa_secret has no subject token.
func (s secret) present() bool { return s.reveal != nil }

// fingerprint is a one-way digest, safe for logs and cache keys.
func (s secret) fingerprint() string { return credentialFingerprint(s.expose()) }

// String gives label, length and fingerprint, e.g. "token(32 chars, fp=Xy3…)".
func (s secret) String() string {
	if s.reveal == nil {
		return "(absent)"
	}
	return fmt.Sprintf("%s(%d chars, fp=%s)", s.label, s.length, s.fingerprint())
}

// GoString covers %#v, which ignores String.
func (s secret) GoString() string { return s.String() }

// MarshalJSON covers json.Marshal, which ignores String.
func (s secret) MarshalJSON() ([]byte, error) { return []byte(`"` + s.String() + `"`), nil }
