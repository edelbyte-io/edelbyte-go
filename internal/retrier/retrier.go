// Package retrier sends a failed call again when that is safe.
//
//	attempt ──ok──────────────────────────────▶ result
//	   │ failed
//	   ▼
//	retry allowed? wait fits the deadline? ──no──▶ the failure
//	   │ yes
//	   ▼
//	warn, wait max(delay, Retry-After) ──closed──▶ the failure
//	   │
//	   ▼
//	attempt (same request id)
package retrier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/api/retry"
	"go.edelbyte.io/sdk/internal/lifecycle"
)

// jitterLow is the smallest share of a delay that is waited: a retry is never at once.
const jitterLow = 0.5

// Retrier runs the calls of one client.
type Retrier struct {
	policy retry.Policy
	// Jitter draws the share of a delay that is waited, from jitterLow to 1. A test fixes it.
	Jitter func() float64
}

// New is a Retrier under policy.
func New(policy retry.Policy) *Retrier {
	return &Retrier{policy: policy, Jitter: func() float64 { return jitterLow + rand.Float64()*(1-jitterLow) }}
}

// Do runs attempt, numbered from 1, until it succeeds, its failure may not be sent again, the attempts are spent, or
// the next wait does not fit in the deadline of ctx. It then returns the last failure unchanged. ctx is the call's: it
// carries the caller's cancellation, the client's close and the deadline, which bound the attempts and the waits
// together. A close during a wait returns the last failure, a cancellation the context error.
func Do[T any](ctx context.Context, r *Retrier, kind Kind, requestID string, log *slog.Logger,
	attempt func(n int) (T, error)) (T, error) {
	for n := 1; ; n++ {
		result, err := attempt(n)
		var f failure.Error
		if err == nil || ctx.Err() != nil || !errors.As(err, &f) || !shouldRetry(kind, f) {
			return result, err
		}
		wait, ok := r.wait(ctx, n, err)
		if !ok {
			return result, err
		}

		log.WarnContext(ctx, "edelbyte: attempt failed, retrying", "attempt", n, "delay", wait,
			"origin", string(f.Origin()), "status", f.HTTPStatus(), "requestId", requestID)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			if lifecycle.Closed(ctx) {
				return result, err
			}
			return result, fmt.Errorf("edelbyte: waiting to retry: %w", ctx.Err())
		}
	}
}

// wait is how long to wait after failed attempt n; false when the call ends with err.
func (r *Retrier) wait(ctx context.Context, n int, err error) (time.Duration, bool) {
	delay, ok := r.policy.Delay(n)
	if !ok {
		return 0, false
	}

	wait := time.Duration(float64(delay) * r.Jitter())
	// Waited in full, past the policy's longest delay.
	var asked interface{ RetryAfter() (time.Duration, bool) }
	if errors.As(err, &asked) {
		after, _ := asked.RetryAfter()
		wait = max(wait, after)
	}

	deadline, bounded := ctx.Deadline()
	return wait, !bounded || wait < time.Until(deadline)
}
