package queryclient

import (
	"context"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/wire"
)

type tokenProviderSource struct {
	provider auth.TokenProvider
}

// fetchedTokenKey carries a token already fetched outside the call deadline.
type fetchedTokenKey struct{}

func newSecuritySource(p auth.TokenProvider) wire.SecuritySource {
	return &tokenProviderSource{provider: p}
}

func (s *tokenProviderSource) BearerAuth(ctx context.Context) (wire.BearerAuth, error) {
	if tok, ok := ctx.Value(fetchedTokenKey{}).(auth.AccessToken); ok {
		return wire.BearerAuth{Token: tok.Token, Scheme: tok.Scheme}, nil
	}
	tok, err := s.provider.GetToken(ctx, auth.TokenRequest{})
	if err != nil {
		return wire.BearerAuth{}, err
	}
	return wire.BearerAuth{Token: tok.Token, Scheme: tok.Scheme}, nil
}
