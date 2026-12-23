package retrier

import (
	"net/http"

	"go.edelbyte.io/sdk/api/failure"
)

// Kind is what a call can do to the cluster, which decides which of its failures are sent again.
type Kind int

const (
	// StateChanging: an ingest, or a management command not sent read-only.
	StateChanging Kind = iota
	// ReadOnly: a query, the read-only path, a status lookup.
	ReadOnly
)

// shouldRetry is the one place that decides which failures are sent again.
//
// A state-changing call only on a 429: after any other answer it may have run. With the cluster's ingest queueing a 429
// can also answer an ingest whose data may be stored, so its resend can store it twice.
func shouldRetry(kind Kind, f failure.Error) bool {
	if f.Origin() == failure.Client || f.Permanent() {
		return false
	}
	return kind == ReadOnly || f.HTTPStatus() == http.StatusTooManyRequests
}
