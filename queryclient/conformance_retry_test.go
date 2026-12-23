package queryclient

// RETRY-1 to RETRY-22 for the query, management and streaming calls, driven by manifest.retry on virtual time. The
// ingest, lookup and wait half is in ingestclient.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/transport/transporttest"
)

func TestRetry_Conformance(t *testing.T) {
	dir := findConformanceDir(t)
	for _, tc := range transporttest.RetryCases(t, dir, "query", "mgmt", "stream") {
		t.Run(tc.ID+"/"+tc.Op+"/"+tc.Name, func(t *testing.T) {
			tc.Run(t, func(t *testing.T, hc *http.Client, log *slog.Logger) (func(context.Context) error, func() error) {
				c, err := New("http://retry.test", WithHTTPClient(hc), WithTrustAll(true),
					WithToken(transporttest.RetryToken), WithLogger(log), WithRetryPolicy(tc.RetryPolicy(t)))
				if err != nil {
					t.Fatal(err)
				}
				// A supplied client has no SDK deadline: set the one an SDK-built client has.
				c.queryTimeout, c.managementTimeout = tc.Timeout(defaultQueryTimeout), tc.Timeout(defaultManagementTimeout)
				c.retrier.Jitter = func() float64 { return tc.Jitter }

				return func(ctx context.Context) error { return retryCall(ctx, c, tc) }, c.Close
			})
		})
	}
}

func retryCall(ctx context.Context, c *V2QueryClient, tc transporttest.RetryCase) error {
	var err error
	switch {
	case tc.Op == "query":
		_, err = c.ExecuteQuery(ctx, "db", "T", nil)
	case tc.Op == "stream":
		err = callCtx(ctx, c, opStream)
	case tc.Kind == "readOnly":
		_, err = c.ExecuteReadOnly(ctx, "db", tc.Csl, nil)
	default:
		_, err = c.ExecuteMgmt(ctx, "db", tc.Csl, nil)
	}
	return err
}

// numberedTokens hands out another token each time.
type numberedTokens struct{ tokenCounter }

func (p *numberedTokens) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	return auth.AccessToken{Token: fmt.Sprint("t", p.n.Add(1))}, nil
}

// A client with no policy retries, a reset included, and sends a token of its own on each attempt: a wait may outlive one.
func TestRetry_DefaultPolicyAndTokenPerAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		script := &transporttest.RetryScript{Dir: findConformanceDir(t), Answers: []transporttest.RetryAnswer{
			{Status: 429}, {Reset: true}, {Status: 503}, {Fixture: "v2_primary_result"},
		}}
		tokens := &numberedTokens{}
		c, err := New("http://retry.test", WithHTTPClient(&http.Client{Transport: script}), WithTrustAll(true),
			WithTokenProvider(tokens), WithLogger(slog.New(slog.DiscardHandler)))
		if err != nil {
			t.Fatal(err)
		}

		if _, err := c.ExecuteQuery(t.Context(), "db", "T", nil); err != nil {
			t.Fatal(err)
		}
		sent := script.Sent()
		if len(sent) != 4 || tokens.n.Load() != 4 {
			t.Fatalf("requests = %d, tokens = %d, want 4 and 4", len(sent), tokens.n.Load())
		}
		for i, r := range sent {
			if got, want := r.Header.Get("Authorization"), fmt.Sprint("Bearer t", i+1); got != want {
				t.Errorf("attempt %d sent %q, want %q", i+1, got, want)
			}
		}
		for i, full := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
			if d := sent[i+1].At.Sub(sent[i].At); d < full/2 || d > full {
				t.Errorf("delay %d = %s, want %s to %s", i+1, d, full/2, full)
			}
		}
	})
}

// Which failures a call is sent again on, where the manifest has no case.
func TestRetry_Requests(t *testing.T) {
	readOnly := func(ctx context.Context, c *V2QueryClient) error {
		_, err := c.ExecuteReadOnly(ctx, "db", ".show tables", nil)
		return err
	}
	mgmt := func(ctx context.Context, c *V2QueryClient) error { return callCtx(ctx, c, opMgmt) }
	stream := func(ctx context.Context, c *V2QueryClient) error { return callCtx(ctx, c, opStream) }
	refused := transporttest.RetryAnswer{Status: 503}
	for name, tc := range map[string]struct {
		call   func(context.Context, *V2QueryClient) error
		first  transporttest.RetryAnswer
		want   int
		status int // of the failure returned; 0 for a result
	}{
		"read-only command, 503": {readOnly, refused, 2, 0},
		"management, 503":        {mgmt, refused, 1, 503},
		// Not permanent, but rows may be out already.
		"stream fails while read": {stream, transporttest.RetryAnswer{Fixture: "errors/v2_inband_permanent_false.json"}, 1, 200},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				script := &transporttest.RetryScript{Dir: findConformanceDir(t), Answers: []transporttest.RetryAnswer{tc.first},
					Then: &transporttest.RetryAnswer{Fixture: "v1_mgmt_show_tables"}}
				c, err := New("http://retry.test", WithHTTPClient(&http.Client{Transport: script}), WithTrustAll(true),
					WithLogger(slog.New(slog.DiscardHandler)))
				if err != nil {
					t.Fatal(err)
				}

				err = tc.call(t.Context(), c)
				if len(script.Sent()) != tc.want {
					t.Errorf("requests = %d, want %d", len(script.Sent()), tc.want)
				}
				var qe *QueryError
				if tc.status == 0 {
					if err != nil {
						t.Error(err)
					}
				} else if !errors.As(err, &qe) || qe.StatusCode != tc.status || qe.Permanent() {
					t.Errorf("err = %v, want a %d that is not permanent", err, tc.status)
				}
			})
		})
	}
}

// The Timeout of a supplied client bounds each attempt, not the call.
func TestRetry_SuppliedClientTimeoutIsPerAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		script := &transporttest.RetryScript{Dir: findConformanceDir(t), Answers: []transporttest.RetryAnswer{
			{Hold: true}, {Fixture: "v2_primary_result"},
		}}
		c, err := New("http://retry.test", WithHTTPClient(&http.Client{Transport: script, Timeout: time.Second}),
			WithTrustAll(true), WithLogger(slog.New(slog.DiscardHandler)))
		if err != nil {
			t.Fatal(err)
		}

		start := time.Now()
		if _, err := c.ExecuteQuery(t.Context(), "db", "T", nil); err != nil || time.Since(start) <= time.Second {
			t.Errorf("err = %v after %s, want a result after the timeout", err, time.Since(start))
		}
	})
}

func TestRetry_InvalidPolicyIsRefused(t *testing.T) {
	if _, err := New("http://localhost", WithRetryPolicy(ExponentialBackoff(0, time.Second, time.Second))); err == nil {
		t.Error("New took a policy of 0 attempts")
	}
}
