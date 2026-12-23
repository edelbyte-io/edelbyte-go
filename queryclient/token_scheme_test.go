package queryclient

import (
	"context"
	"testing"

	"go.edelbyte.io/sdk/auth"
)

// The token's scheme reaches the wire on every query-side call, as it does on ingest, so an
// AwsIamTokenProvider works through WithTokenProvider directly. An empty scheme is "Bearer".
func TestTokenScheme_SentOnEveryQueryCall(t *testing.T) {
	for _, tc := range []struct {
		name   string
		scheme string
		want   string
	}{
		{"aws iam scheme", auth.AwsIamScheme, auth.AwsIamScheme + " proof"},
		{"empty scheme", "", "Bearer proof"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := auth.NewUserTokenProvider("scheme-test", func(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
				return auth.AccessToken{Token: "proof", Scheme: tc.scheme}, nil
			})
			rt := newReadOnlyTransport(t)
			c := newReadOnlyClient(t, rt, provider)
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
				if got := r.header.Values("Authorization"); len(got) != 1 || got[0] != tc.want {
					t.Errorf("request %d (%s): Authorization = %q, want %q", i, r.path, got, tc.want)
				}
			}
		})
	}
}
