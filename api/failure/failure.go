// Package failure is the classification every failed call of the SDK carries: whether sending
// the same request again can succeed (Permanent), where the failure came from (Origin), the
// HTTP status of the answer that carried it, the engine's error code and the request id.
//
// The query and ingest clients re-export Error, Origin and its values, so applications import
// those; they are the same types, so Error and Origin are public API of both clients. Error is
// implemented by the SDK's own error types only: do not implement it in your own code, it may gain
// methods. The functions Permanent, OriginOf and ShowStatus are for the SDK's own use, and the
// package is public only so the query, ingest and trustedendpoints packages can share it.
package failure

import (
	"crypto/tls"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.edelbyte.io/sdk/internal/lifecycle"
)

// Origin says who failed.
type Origin string

const (
	// Service: an answer arrived and carried the failure (a non-2xx status, an in-band error,
	// an undecodable 2xx body). It always has an HTTP status.
	Service Origin = "service"
	// Transport: the request was sent or attempted and the connection failed, the call's deadline
	// fired, or the client was closed while the call ran. It has a status only when the status
	// line had arrived (a stream cut after its 200).
	Transport Origin = "transport"
	// Client: nothing was sent. The SDK refused the call before sending it.
	Client Origin = "client"
)

// Error is implemented by every error the SDK raises for a failed call: *QueryError and
// *IngestError, the errors that embed them, the untrusted-endpoint error, and the refusal of a
// cluster URL with credentials in it. Match it with
// errors.As:
//
//	var f failure.Error
//	if errors.As(err, &f) && f.Permanent() { ... }
//
// A caller's own cancellation, a token provider's failure and a result-shape mismatch are not
// of this family.
type Error interface {
	error
	// Permanent reports whether sending the same request again, on the same client, cannot
	// succeed without a change by the caller or an operator.
	Permanent() bool
	// Origin says where the failure came from.
	Origin() Origin
	// ErrorCode is the engine's error code, or "" when the engine sent none.
	ErrorCode() string
	// HTTPStatus is the HTTP status of the answer that carried the failure, or 0 when no answer did.
	HTTPStatus() int
	// ClientRequestID is the request id the call was sent with, or "" when nothing was sent.
	ClientRequestID() string
}

// OriginOf is the origin of an error that did not name one: a status means an answer arrived.
func OriginOf(origin Origin, status int) Origin {
	switch {
	case origin != "":
		return origin
	case status != 0:
		return Service
	default:
		return Transport
	}
}

// Permanent is the verdict of an error: the engine's when it sent one (verdict is not nil), else
// the SDK's rule. cause is the error's cause, read by type only, never by message.
//
//	client origin       permanent: nothing was sent, only a change by the caller helps
//	transport origin    not permanent, except a rejected TLS certificate and a client closed
//	                    during the call
//	service origin      408, 429 and every 5xx but 501 and 505 are not permanent; everything
//	                    else is, an in-band error and an undecodable body included
func Permanent(verdict *bool, origin Origin, status int, cause error) bool {
	if verdict != nil {
		return *verdict
	}
	switch origin {
	case Client:
		return true
	case Transport:
		return errors.Is(cause, lifecycle.ErrClosed) || certificateRejected(cause)
	}
	switch {
	case status == http.StatusRequestTimeout, status == http.StatusTooManyRequests:
		return false
	case status == http.StatusNotImplemented, status == http.StatusHTTPVersionNotSupported:
		return true
	case status >= 500 && status <= 599:
		return false
	}
	return true
}

// certificateRejected reports whether err holds a failed certificate check. The TLS client wraps every
// verification failure (untrusted issuer, another host's name, expired) in a *tls.CertificateVerificationError. The
// same server presents the same certificate on a retry, so it fails again. A handshake cut or timed out is not one.
func certificateRejected(err error) bool {
	var verify *tls.CertificateVerificationError
	return errors.As(err, &verify)
}

// RetryAfter is the delay a 429 or 503 answer asks for in its Retry-After header: delta-seconds, or an HTTP date less
// now. It is nil for any other status, no header, a negative or unparseable value, and a date already past. The value
// is kept as given, with no ceiling.
func RetryAfter(status int, header string, now time.Time) *time.Duration {
	if status != http.StatusTooManyRequests && status != http.StatusServiceUnavailable {
		return nil
	}

	var d time.Duration
	header = strings.TrimSpace(header)
	// ParseUint takes digits only: a sign is not delta-seconds.
	switch secs, err := strconv.ParseUint(header, 10, 64); {
	case err == nil && secs <= uint64(math.MaxInt64/time.Second):
		d = time.Duration(secs) * time.Second
	default:
		date, err := http.ParseTime(header)
		if err != nil {
			return nil
		}
		d = date.Sub(now)
	}

	if d < 0 {
		return nil
	}
	return &d
}

// ShowStatus reports whether an error's text names its status: an answer other than a 200, which
// carries an in-band error and has always been quiet about it.
func ShowStatus(status int) bool { return status != 0 && status != http.StatusOK }
