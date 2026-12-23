package queryclient

import (
	"context"
	"testing"

	"go.edelbyte.io/sdk/auth"
)

// An empty token (auth.NoOp, the default provider, also chosen by a nil provider) sends no
// Authorization header on any query-side call, never a bare "Bearer ". The static-token run is the control that the
// transport does record the header when there is one.
func TestEmptyToken_SendsNoAuthorizationHeader(t *testing.T) {
	for _, tc := range []struct {
		name     string
		provider auth.TokenProvider
		want     []string
	}{
		{"empty token", auth.NoOp, nil},
		{"nil provider", nil, nil},
		{"static token", auth.NewStaticTokenProvider("t"), []string{"Bearer t"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := newReadOnlyTransport(t)
			c := newReadOnlyClient(t, rt, tc.provider)
			ctx := context.Background()

			if _, err := c.ExecuteQuery(ctx, "db", "Logs | take 1", nil); err != nil {
				t.Fatalf("ExecuteQuery: %v", err)
			}
			if _, err := c.ExecuteMgmt(ctx, "db", ".show tables", nil); err != nil {
				t.Fatalf("ExecuteMgmt: %v", err)
			}
			stream, err := c.ExecuteQueryStreaming(ctx, "db", "Logs | take 1", nil)
			if err != nil {
				t.Fatalf("ExecuteQueryStreaming: %v", err)
			}
			if err := stream.Close(); err != nil {
				t.Fatalf("stream.Close: %v", err)
			}
			if _, err := c.ExecuteReadOnly(ctx, "db", "Logs | take 1", nil); err != nil {
				t.Fatalf("ExecuteReadOnly: %v", err)
			}

			if len(rt.requests) != 4 {
				t.Fatalf("sent %d request(s), want 4", len(rt.requests))
			}
			for i, r := range rt.requests {
				got := r.header.Values("Authorization")
				if len(got) != len(tc.want) || (len(got) == 1 && got[0] != tc.want[0]) {
					t.Errorf("request %d (%s): Authorization = %q, want %q", i, r.path, got, tc.want)
				}
			}
		})
	}
}
