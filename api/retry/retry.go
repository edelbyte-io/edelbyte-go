// Package retry is the policy of a client's retries: how many times a failed call is sent, and how long the client
// waits in between. Set it with WithRetryPolicy of the query or the ingest client, which re-export the names of this
// package.
//
// A policy sets only the attempts and the delays. Which failures are sent again is fixed by the SDK, and no policy
// widens it: a read on any failure that is not permanent; an ingest or a command that may change state only on a 429.
package retry

import (
	"fmt"
	"time"
)

// The policy of a client built without one.
const (
	defaultAttempts   = 4
	defaultFirstDelay = time.Second
	defaultMaxDelay   = 30 * time.Second
)

// Policy is NoRetry or ExponentialBackoff. The zero value is the default, ExponentialBackoff(4, 1 s, 30 s).
type Policy struct {
	maxAttempts int
	firstDelay  time.Duration
	maxDelay    time.Duration
	err         error
}

// NoRetry sends every call once.
func NoRetry() Policy { return Policy{maxAttempts: 1} }

// ExponentialBackoff sends a call at most maxAttempts times, the first included. It waits firstDelay before the first
// retry and doubles it for each one after, up to maxDelay; each delay is shortened by a random share of up to a half.
// A longer Retry-After is waited in full. The client's constructor refuses maxAttempts under 1, a firstDelay that is
// not positive and a maxDelay under firstDelay.
func ExponentialBackoff(maxAttempts int, firstDelay, maxDelay time.Duration) Policy {
	p := Policy{maxAttempts: maxAttempts, firstDelay: firstDelay, maxDelay: maxDelay}
	switch {
	case maxAttempts < 1:
		p.err = fmt.Errorf("edelbyte: retry policy: maxAttempts is %d, must be at least 1", maxAttempts)
	case firstDelay <= 0:
		p.err = fmt.Errorf("edelbyte: retry policy: firstDelay is %s, must be positive", firstDelay)
	case maxDelay < firstDelay:
		p.err = fmt.Errorf("edelbyte: retry policy: maxDelay is %s, must be at least firstDelay (%s)", maxDelay, firstDelay)
	}

	return p
}

// Err is why the policy is refused, or nil. It is for the SDK's own use.
func (p Policy) Err() error { return p.err }

// Delay is the longest wait before retry n, counted from 1, and false when the attempts are spent. With the default:
// 1 s, 2 s, 4 s, then false. It is for the SDK's own use.
func (p Policy) Delay(n int) (time.Duration, bool) {
	if p == (Policy{}) {
		p = ExponentialBackoff(defaultAttempts, defaultFirstDelay, defaultMaxDelay)
	}
	if n >= p.maxAttempts {
		return 0, false
	}

	delay := p.firstDelay
	for range n - 1 {
		// Before doubling, so it never overflows.
		if delay > p.maxDelay/2 {
			return p.maxDelay, true
		}
		delay *= 2
	}
	return delay, true
}
