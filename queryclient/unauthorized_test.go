package queryclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"go.edelbyte.io/sdk/auth"
)

// invalidatingProvider counts Invalidate calls.
type invalidatingProvider struct {
	auth.TokenProvider
	invalidated atomic.Int32
}

func (p *invalidatingProvider) Invalidate(auth.TokenRequest) { p.invalidated.Add(1) }

// AUTH-9: a 401 drops the cached token so the next call fetches a new one; the call is not retried.
func TestUnauthorizedInvalidatesToken(t *testing.T) {
	calls := map[string]func(c *V2QueryClient) error{
		"query": func(c *V2QueryClient) error {
			_, err := c.ExecuteQuery(context.Background(), "db", "T", nil)
			return err
		},
		"mgmt": func(c *V2QueryClient) error {
			_, err := c.ExecuteMgmt(context.Background(), "db", ".show tables", nil)
			return err
		},
		"streaming": func(c *V2QueryClient) error {
			_, err := c.ExecuteQueryStreaming(context.Background(), "db", "T", nil)
			return err
		},
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte("token rejected"))
			}))
			defer srv.Close()

			p := &invalidatingProvider{TokenProvider: auth.NewStaticTokenProvider("t")}
			c, err := New(srv.URL, WithTokenProvider(p))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer func() { _ = c.Close() }()

			var qe *QueryError
			if err := call(c); !errors.As(err, &qe) || qe.StatusCode != http.StatusUnauthorized {
				t.Fatalf("err = %v, want a 401 QueryError", err)
			}
			if got := p.invalidated.Load(); got != 1 {
				t.Errorf("Invalidate calls = %d, want 1", got)
			}
			if got := hits.Load(); got != 1 {
				t.Errorf("requests = %d, want 1 (no retry)", got)
			}
		})
	}
}
