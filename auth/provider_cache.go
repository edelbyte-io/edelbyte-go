package auth

import (
	"context"
	"log/slog"
)

// providerCache caches a built-in provider's tokens, which it otherwise fetched on every call.
// Single-flight, proactive refresh and back-off come from DefaultTokenManager:
//
//	provider.GetToken --> manager --hit--> cached token
//	                         '--miss / due--> fetch --> IdP
type providerCache struct {
	manager *DefaultTokenManager
}

// fetchFunc acquires a new token from the identity provider.
type fetchFunc func(ctx context.Context, request TokenRequest) (AccessToken, error)

func newProviderCache(keyOf func(TokenRequest) CacheKey, fetch fetchFunc, log *slog.Logger) *providerCache {
	f := &fetcher{keyOf: keyOf, fetch: fetch}
	return &providerCache{manager: newManager(f, NewInMemoryTokenCache(), WithTokenManagerLogger(log))}
}

// GetToken returns the cached token, or fetches one. A failure is the provider's own error, not
// the manager's wrapper.
func (c *providerCache) GetToken(ctx context.Context, request TokenRequest) (AccessToken, error) {
	token, err := c.manager.GetToken(ctx, request)
	if refresh, ok := err.(*TokenRefreshError); ok {
		return AccessToken{}, refresh.Cause
	}
	return token, err
}

func (c *providerCache) Invalidate(request TokenRequest) { c.manager.Invalidate(request) }

// Close cancels background refreshes.
func (c *providerCache) Close() error { return c.manager.Close() }

// fetcher adapts a provider's raw fetch to the manager's delegate.
type fetcher struct {
	keyOf func(TokenRequest) CacheKey
	fetch fetchFunc
}

func (f *fetcher) GetToken(ctx context.Context, request TokenRequest) (AccessToken, error) {
	return f.fetch(ctx, request)
}

func (f *fetcher) CacheKeyFor(request TokenRequest) CacheKey { return f.keyOf(request) }

func (f *fetcher) Close() error { return nil }
