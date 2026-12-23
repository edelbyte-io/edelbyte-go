package ingestclient

// RETRY-2, RETRY-3, RETRY-10 to RETRY-12, RETRY-17 and RETRY-22 for the ingest, the status lookup and the wait, driven
// by manifest.retry on virtual time. The query half is in queryclient.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/transport/transporttest"
)

// retryLookup asks for the id of the manifest's rows.
var retryLookup = IngestionStatusFilter{Database: "db", Table: "t",
	IDs: []uuid.UUID{uuid.MustParse("7f3c1a2e-0b4d-4c6e-8a1f-2b3c4d5e6f70")}}

func TestRetry_Conformance(t *testing.T) {
	dir := findConformanceDir(t)
	for _, tc := range transporttest.RetryCases(t, dir, "ingest", "lookup", "wait") {
		t.Run(tc.ID+"/"+tc.Op+"/"+tc.Name, func(t *testing.T) {
			tc.Run(t, func(t *testing.T, hc *http.Client, log *slog.Logger) (func(context.Context) error, func() error) {
				c := retryClient(t, hc, WithToken(transporttest.RetryToken), WithLogger(log),
					WithRetryPolicy(tc.RetryPolicy(t)))
				// A supplied client has no SDK deadline: set the one an SDK-built client has.
				c.timeout = tc.Timeout(defaultIngestTimeout)

				return func(ctx context.Context) error { return retryCall(ctx, c, tc.Op) }, c.Close
			})
		})
	}
}

func retryClient(t *testing.T, hc *http.Client, opts ...ClientOption) *DirectIngestClient {
	t.Helper()
	c, err := NewDirectIngestClient("http://retry.test", append([]ClientOption{WithHTTPClient(hc), WithTrustAll(true),
		WithLogger(slog.New(slog.DiscardHandler))}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	c.retrier.Jitter = func() float64 { return 1 }
	return c
}

func retryCall(ctx context.Context, c *DirectIngestClient, op string) error {
	var err error
	switch op {
	case "ingest":
		_, err = c.IngestStream(ctx, "db", "t", csvStream("a,b\n"+transporttest.RetryData+",2\n"),
			IngestOptions{Tag: transporttest.RetryTag})
	case "lookup":
		_, err = c.QueryIngestionStatus(ctx, retryLookup, 0)
	case "wait":
		_, err = c.WaitForIngestionStatus(ctx, []IngestionStatusFilter{retryLookup}, IngestionWaitOptions{})
	}
	return err
}

// A Retry-After past the lookup's own deadline is not waited: the lookup, or the wait's poll, ends with that answer.
func TestRetry_RetryAfterPastTheLookupDeadline(t *testing.T) {
	for _, op := range []string{"lookup", "wait"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				script := &transporttest.RetryScript{Then: &transporttest.RetryAnswer{Status: 503,
					Headers: map[string]string{"Retry-After": "7200"}}}
				err := retryCall(t.Context(), retryClient(t, &http.Client{Transport: script}), op)

				var ie *IngestError
				if !errors.As(err, &ie) || ie.StatusCode != http.StatusServiceUnavailable || len(script.Sent()) != 1 {
					t.Errorf("err = %v after %d requests, want the 503 after 1", err, len(script.Sent()))
				}
			})
		})
	}
}

// The end of the wait cuts a retry's wait: a timed-out wait, not the failure of its poll.
func TestRetry_TheWaitsTimeoutCutsARetryWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		script := &transporttest.RetryScript{Then: &transporttest.RetryAnswer{Status: 503,
			Headers: map[string]string{"Retry-After": "20"}}}
		c := retryClient(t, &http.Client{Transport: script})

		start := time.Now()
		res, err := c.WaitForIngestionStatus(t.Context(), []IngestionStatusFilter{retryLookup},
			IngestionWaitOptions{Timeout: 15 * time.Second})
		if err != nil || !res.TimedOut() || time.Since(start) != 15*time.Second || len(script.Sent()) != 1 {
			t.Errorf("timedOut = %v, err = %v after %s and %d requests, want timed out at 15 s after 1", res.TimedOut(), err,
				time.Since(start), len(script.Sent()))
		}
	})
}

// Close during a retry wait returns the failure that was logged, one with no status too.
func TestRetry_CloseDuringALookupsWaitReturnsTheFailure(t *testing.T) {
	for _, op := range []string{"lookup", "wait"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				script := &transporttest.RetryScript{Then: &transporttest.RetryAnswer{Reset: true}}
				log := &transporttest.RetryLog{}
				c := retryClient(t, &http.Client{Transport: script}, WithLogger(log.Logger()))
				done := make(chan error, 1)
				go func() { done <- retryCall(t.Context(), c, op) }()
				for len(script.Sent()) == 0 {
					time.Sleep(100 * time.Millisecond)
				}
				_ = c.Close()

				err := <-done
				if !errors.Is(err, syscall.ECONNRESET) || errors.Is(err, ErrClosed) || len(script.Sent()) != 1 {
					t.Errorf("err = %v after %d requests, want the reset after 1", err, len(script.Sent()))
				}
				if n := len(log.Lines(t, slog.LevelError)); n != 1 {
					t.Errorf("error lines = %d, want 1", n)
				}
			})
		})
	}
}

// numberedTokens hands out another token each time.
type numberedTokens struct{ traceCountingProvider }

func (p *numberedTokens) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	return auth.AccessToken{Token: fmt.Sprint("t", p.n.Add(1))}, nil
}

// Each attempt of an ingest sends a token of its own: a wait may outlive one.
func TestRetry_IngestTokenPerAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		script := &transporttest.RetryScript{Answers: []transporttest.RetryAnswer{{Status: 429}, {Status: 202}}}
		c := retryClient(t, &http.Client{Transport: script}, WithTokenProvider(&numberedTokens{}))
		if err := retryCall(t.Context(), c, "ingest"); err != nil {
			t.Fatal(err)
		}
		for i, r := range script.Sent() {
			if got, want := r.Header.Get("Authorization"), fmt.Sprint("Bearer t", i+1); got != want {
				t.Errorf("attempt %d sent %q, want %q", i+1, got, want)
			}
		}
	})
}

// slowSecondToken answers at once, then holds until its context ends.
type slowSecondToken struct{ traceCountingProvider }

func (p *slowSecondToken) GetToken(ctx context.Context, _ auth.TokenRequest) (auth.AccessToken, error) {
	if p.n.Add(1) > 1 {
		<-ctx.Done()
		return auth.AccessToken{}, ctx.Err()
	}
	return auth.AccessToken{Token: "t"}, nil
}

// The deadline that passes while a retry fetches its token is the ingest's, not a token provider failure.
func TestRetry_IngestDeadlineDuringTheTokenFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		script := &transporttest.RetryScript{Then: &transporttest.RetryAnswer{Status: 429}}
		log := &transporttest.RetryLog{}
		c := retryClient(t, &http.Client{Transport: script}, WithTokenProvider(&slowSecondToken{}), WithLogger(log.Logger()))
		c.timeout = 5 * time.Second

		err := retryCall(t.Context(), c, "ingest")
		var ie *IngestError
		if !errors.As(err, &ie) || !errors.Is(err, context.DeadlineExceeded) || ie.Permanent() || ie.RequestID == "" || ie.SourceID == "" {
			t.Fatalf("err = %#v, want the ingest's deadline with its ids", err)
		}
		if n := len(log.Lines(t, slog.LevelError)); n != 1 || len(script.Sent()) != 1 {
			t.Errorf("error lines = %d, requests = %d, want 1 and 1", n, len(script.Sent()))
		}
	})
}

func TestRetry_InvalidPolicyIsRefused(t *testing.T) {
	if _, err := NewDirectIngestClient("http://localhost", WithRetryPolicy(ExponentialBackoff(4, 0, time.Second))); err == nil {
		t.Error("NewDirectIngestClient took a first delay of 0")
	}
}
