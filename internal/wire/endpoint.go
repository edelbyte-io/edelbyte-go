package wire

import (
	"strings"

	"go.edelbyte.io/sdk/api/failure"
)

// CheckEndpoint refuses a cluster URL with an "@" in it. The clients authenticate with a token,
// and net/http prints the URL in its errors: the user name, or for a URL it cannot parse, the
// password too. Any "@" is refused, not only one net/url reads as userinfo: a password with an
// unencoded "#", "?" or "/", or a scheme-relative URL, hides the userinfo from a text check, and a
// cluster URL has no use for an "@" elsewhere.
func CheckEndpoint(raw string) error {
	if strings.Contains(raw, "@") {
		return &EndpointCredentialsError{}
	}
	return nil
}

// EndpointCredentialsError is the refusal of CheckEndpoint. Its message does not show the URL.
type EndpointCredentialsError struct{}

func (*EndpointCredentialsError) Error() string {
	return `edelbyte: the cluster URL must not contain "@", so it cannot embed credentials ` +
		"(user:password@host); authenticate with a token provider instead"
}

// Permanent is true: only a change of the URL fixes it.
func (*EndpointCredentialsError) Permanent() bool { return true }

// Origin is failure.Client: nothing was sent.
func (*EndpointCredentialsError) Origin() failure.Origin { return failure.Client }

// ErrorCode is "": the engine was never asked.
func (*EndpointCredentialsError) ErrorCode() string { return "" }

// HTTPStatus is 0: no answer.
func (*EndpointCredentialsError) HTTPStatus() int { return 0 }

// ClientRequestID is "": no request was made.
func (*EndpointCredentialsError) ClientRequestID() string { return "" }

var _ failure.Error = (*EndpointCredentialsError)(nil)
