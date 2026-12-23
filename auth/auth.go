package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// AccessToken represents a bearer token and optional expiry.
//
// ExpiresAt == nil means the token is treated as non-expiring;
// the upstream provider/vendor SDK manages lifetime externally.
//
// Scheme is the Authorization scheme Token must be sent under, e.g. "Bearer"
// or AwsIamScheme. Empty means "Bearer".
type AccessToken struct {
	Token     string
	Scheme    string
	ExpiresAt *time.Time
}

// DefaultScheme is the Authorization scheme assumed when AccessToken.Scheme is empty.
const DefaultScheme = "Bearer"

const expirySkew = 2 * time.Minute

// RefreshWindow is how far before expiry a proactive background refresh is triggered.
const RefreshWindow = 5 * time.Minute

// String deliberately omits Token.
//
// Without this, fmt's %v and %+v — and anything that reaches for them, including
// slog and log.Printf — print the bearer token verbatim. Callers log this struct,
// embed it in their own types, and hand it to structured loggers, so a comment
// saying "never log this" is not a control. It applies to every provider.
func (t AccessToken) String() string {
	scheme := t.Scheme
	if scheme == "" {
		scheme = DefaultScheme
	}
	expiry := "none"
	if t.ExpiresAt != nil {
		expiry = t.ExpiresAt.UTC().Format(time.RFC3339)
	}
	return fmt.Sprintf("AccessToken{Scheme: %s, ExpiresAt: %s, TokenLen: %d}", scheme, expiry, len(t.Token))
}

// GoString covers %#v, which ignores String. Token is exported, so fmt reached
// it through a caller's struct at any depth.
func (t AccessToken) GoString() string { return t.String() }

// MarshalJSON covers a caller serialising a struct that holds a token — a
// cache, a debug endpoint, a crash report. encoding/json ignores String.
//
// Emits the redacted string, not a token-less object, so Marshal/Unmarshal
// fails loudly instead of yielding an empty Token.
func (t AccessToken) MarshalJSON() ([]byte, error) { return json.Marshal(t.String()) }

func (t AccessToken) IsExpired(now time.Time) bool {
	if t.ExpiresAt == nil {
		return false
	}
	return now.After(t.ExpiresAt.Add(-expirySkew))
}

// ShouldRefresh is used only by DefaultTokenManager to trigger proactive background refresh.
// TokenProvider implementations do not need to call this.
func (t AccessToken) ShouldRefresh(now time.Time) bool {
	if t.ExpiresAt == nil {
		return false
	}
	return now.After(t.ExpiresAt.Add(-RefreshWindow))
}

// TokenRequest carries context for token acquisition (audience, scopes, tenant).
type TokenRequest struct {
	Audience string
	Scopes   []string
	Tenant   string
}

// CacheKey uniquely identifies a cached token entry.
type CacheKey struct {
	Provider string
	Tenant   string
	ClientID string
	Audience string
	Scopes   string
}

// TokenProvider is the interface every SDK builder accepts for authentication.
type TokenProvider interface {
	GetToken(ctx context.Context, request TokenRequest) (AccessToken, error)
	CacheKeyFor(request TokenRequest) CacheKey
	Close() error
}

// NoOp is a convenience singleton for unauthenticated clusters.
var NoOp TokenProvider = &NoOpTokenProvider{}

// UserTokenFunc is the callback type for UserTokenProvider. Any error it returns is
// wrapped in a ProviderUnavailableError, whose Error() includes the underlying error's
// message text — do not embed tokens, secrets, or other sensitive material in it.
type UserTokenFunc func(ctx context.Context, request TokenRequest) (AccessToken, error)

// UserTokenProvider wraps a user-supplied callback as a TokenProvider.
type UserTokenProvider struct {
	fn         UserTokenFunc
	providerID string
}

// NewUserTokenProvider creates a UserTokenProvider with the given providerID and callback.
func NewUserTokenProvider(providerID string, fn UserTokenFunc) *UserTokenProvider {
	return &UserTokenProvider{fn: fn, providerID: providerID}
}

func (p *UserTokenProvider) GetToken(ctx context.Context, request TokenRequest) (AccessToken, error) {
	token, err := p.fn(ctx, request)
	if err != nil {
		return AccessToken{}, &ProviderUnavailableError{Cause: err}
	}
	return token, nil
}

func (p *UserTokenProvider) CacheKeyFor(request TokenRequest) CacheKey {
	return CacheKey{Provider: p.providerID, Tenant: request.Tenant, Audience: request.Audience, Scopes: joinScopes(request.Scopes)}
}

func (p *UserTokenProvider) Close() error { return nil }

// StaticTokenProvider always returns the same pre-issued token.
type StaticTokenProvider struct {
	token secret
}

// NewStaticTokenProvider creates a StaticTokenProvider wrapping the given bearer token string.
func NewStaticTokenProvider(token string) *StaticTokenProvider {
	return &StaticTokenProvider{token: secretOf(token, "token")}
}

func (p *StaticTokenProvider) GetToken(_ context.Context, _ TokenRequest) (AccessToken, error) {
	return AccessToken{Token: p.token.expose()}, nil
}

func (p *StaticTokenProvider) CacheKeyFor(request TokenRequest) CacheKey {
	return CacheKey{Provider: "static", Audience: request.Audience, Scopes: joinScopes(request.Scopes), Tenant: request.Tenant}
}

func (p *StaticTokenProvider) Close() error { return nil }

// NoOpTokenProvider returns an empty token — used for unauthenticated clusters.
type NoOpTokenProvider struct{}

func (p *NoOpTokenProvider) GetToken(_ context.Context, _ TokenRequest) (AccessToken, error) {
	return AccessToken{}, nil
}
func (p *NoOpTokenProvider) CacheKeyFor(_ TokenRequest) CacheKey { return CacheKey{Provider: "noop"} }
func (p *NoOpTokenProvider) Close() error                        { return nil }

// TokenCache is a pluggable cache for DefaultTokenManager.
type TokenCache interface {
	Get(key CacheKey) (AccessToken, bool)
	Put(key CacheKey, token AccessToken)
	Invalidate(key CacheKey)
}

// InMemoryTokenCache is a simple sync.Map-backed TokenCache.
type InMemoryTokenCache struct{ m sync.Map }

// NewInMemoryTokenCache creates an empty InMemoryTokenCache.
func NewInMemoryTokenCache() *InMemoryTokenCache { return &InMemoryTokenCache{} }

func (c *InMemoryTokenCache) Get(key CacheKey) (AccessToken, bool) {
	v, ok := c.m.Load(key)
	if !ok {
		return AccessToken{}, false
	}
	token, ok := v.(AccessToken)
	return token, ok
}
func (c *InMemoryTokenCache) Put(key CacheKey, token AccessToken) { c.m.Store(key, token) }
func (c *InMemoryTokenCache) Invalidate(key CacheKey)             { c.m.Delete(key) }

// TokenManager extends TokenProvider with cache invalidation.
type TokenManager interface {
	TokenProvider
	Invalidate(request TokenRequest)
}

// DefaultTokenManager adds in-memory caching, lock striping, single-flight refresh,
// and proactive background refresh. Use only with providers that have no internal caching.
type DefaultTokenManager struct {
	delegate TokenProvider
	cache    TokenCache
	// locks are one-slot semaphores rather than mutexes, so a waiter gives up when its ctx ends.
	locks [lockStripes]chan struct{}
	// refreshAt is when each token this manager fetched is due for proactive refresh; see refreshPoint.
	refreshAt sync.Map
	// refreshing holds the keys with a background refresh in flight: one per key.
	refreshing sync.Map
	// background bounds background refreshes; Close cancels it.
	background context.Context
	stop       context.CancelFunc
	// refreshTimeout bounds each background refresh, so a hung provider frees the key's lock.
	refreshTimeout time.Duration
	// log is nil when the caller set no logger; logger() then returns slog.Default().
	log *slog.Logger
}

// lockStripes is the number of locks shared by all cache keys.
const lockStripes = 16

// retryAfter is the wait after a failed background refresh before the next one.
const retryAfter = 30 * time.Second

// backgroundRefreshTimeout bounds a background refresh. It ends one that hangs, so callers are not
// blocked behind it once the token expires; the refresh then counts as failed and backs off.
const backgroundRefreshTimeout = 30 * time.Second

// refreshMode says which cached token a fetch may reuse.
type refreshMode int

const (
	// refreshBlocking: the cached token expired; reuse one another caller fetched meanwhile.
	refreshBlocking refreshMode = iota
	// refreshProactive: the token is valid but due; reuse it only if a refresh already landed.
	refreshProactive
)

// TokenManagerOption configures a DefaultTokenManager.
type TokenManagerOption func(*DefaultTokenManager)

// WithTokenManagerLogger sets the logger the manager writes to. Defaults to slog.Default(),
// looked up at each log call.
func WithTokenManagerLogger(l *slog.Logger) TokenManagerOption {
	return func(m *DefaultTokenManager) { m.log = l }
}

// logger returns the manager's logger, or slog.Default() when none was set.
func (m *DefaultTokenManager) logger() *slog.Logger {
	if m.log != nil {
		return m.log
	}
	return slog.Default()
}

// NewDefaultTokenManager wraps delegate with caching via the provided TokenCache.
func NewDefaultTokenManager(delegate TokenProvider, cache TokenCache, opts ...TokenManagerOption) *DefaultTokenManager {
	m := newManager(delegate, cache, opts...)
	m.logger().Warn("DefaultTokenManager enabled — only use with providers that have no internal caching. " +
		"Wrapping Azure Identity, AWS SDK, or MSAL adds a redundant cache layer and may cause stale tokens. " +
		"Not recommended for production unless your token supplier has no built-in cache.")
	return m
}

// newManager builds a manager without the warning; the built-in providers cache through it.
func newManager(delegate TokenProvider, cache TokenCache, opts ...TokenManagerOption) *DefaultTokenManager {
	m := &DefaultTokenManager{delegate: delegate, cache: cache, refreshTimeout: backgroundRefreshTimeout}
	for i := range m.locks {
		m.locks[i] = make(chan struct{}, 1)
	}
	m.background, m.stop = context.WithCancel(context.Background())
	for _, o := range opts {
		o(m)
	}
	return m
}

func (m *DefaultTokenManager) GetToken(ctx context.Context, request TokenRequest) (AccessToken, error) {
	key := m.CacheKeyFor(request)
	now := time.Now()

	// Valid: serve it, and refresh in the background once it is due.
	if token, ok := m.cache.Get(key); ok && !token.IsExpired(now) {
		m.logger().Debug("auth: cache hit", "provider", key.Provider, "audience", key.Audience)
		if m.isDue(key, token, now) {
			m.launchRefresh(key, request)
		}
		return token, nil
	}

	return m.fetch(ctx, key, request, refreshBlocking)
}

// fetch gets a new token under the key's lock, unless mode allows reusing the cached one.
func (m *DefaultTokenManager) fetch(ctx context.Context, key CacheKey, request TokenRequest, mode refreshMode) (AccessToken, error) {
	lock := m.locks[stripeFor(key)]
	select {
	case lock <- struct{}{}:
	case <-ctx.Done():
		return AccessToken{}, ctx.Err()
	}
	defer func() { <-lock }()

	now := time.Now()
	token, ok := m.cache.Get(key)
	if ok && !token.IsExpired(now) && (mode == refreshBlocking || !m.isDue(key, token, now)) {
		return token, nil
	}

	m.logger().Debug("auth: refresh start", "provider", key.Provider, "audience", key.Audience)
	token, err := m.delegate.GetToken(ctx, request)
	if err != nil {
		return AccessToken{}, &TokenRefreshError{Cause: err}
	}

	m.cache.Put(key, token)
	m.recordRefreshPoint(key, token)
	m.logger().Debug("auth: refresh complete", "provider", key.Provider, "audience", key.Audience)
	return token, nil
}

// launchRefresh starts at most one background refresh per key.
func (m *DefaultTokenManager) launchRefresh(key CacheKey, request TokenRequest) {
	if _, busy := m.refreshing.LoadOrStore(key, struct{}{}); busy {
		return
	}

	go func() {
		defer m.refreshing.Delete(key)

		ctx, cancel := context.WithTimeout(m.background, m.refreshTimeout)
		defer cancel()
		_, err := m.fetch(ctx, key, request, refreshProactive)
		if err == nil || m.background.Err() != nil {
			return
		}

		m.logger().Warn("auth: background refresh failed", "provider", key.Provider, "audience", key.Audience, "error", err)

		// Back off: an IdP outage must not turn every call into another attempt. Expiry still forces a fetch.
		m.refreshAt.Store(key, time.Now().Add(retryAfter))
	}()
}

// isDue reports whether token should be refreshed. Tokens this manager fetched carry their own
// refresh point; any other entry (e.g. from a shared cache) falls back to RefreshWindow.
func (m *DefaultTokenManager) isDue(key CacheKey, token AccessToken, now time.Time) bool {
	at, ok := m.refreshAt.Load(key)
	if !ok {
		return token.ShouldRefresh(now)
	}
	return !now.Before(at.(time.Time))
}

func (m *DefaultTokenManager) recordRefreshPoint(key CacheKey, token AccessToken) {
	at, ok := refreshPoint(time.Now(), token)
	if !ok {
		m.refreshAt.Delete(key)
		return
	}
	m.refreshAt.Store(key, at)
}

// refreshPoint is when to refresh token, fetched at now: RefreshWindow before expiry, or halfway
// through its usable life (lifetime less expirySkew) when that comes later.
// 1 h token -> after 55 min. 300 s token -> after 90 s, not on every call.
func refreshPoint(now time.Time, token AccessToken) (time.Time, bool) {
	if token.ExpiresAt == nil {
		return time.Time{}, false
	}

	lifetime := token.ExpiresAt.Sub(now)
	byWindow := lifetime - RefreshWindow
	halfUsable := (lifetime - expirySkew) / 2
	return now.Add(max(byWindow, halfUsable)), true
}

func (m *DefaultTokenManager) Invalidate(request TokenRequest) {
	key := m.CacheKeyFor(request)
	m.refreshAt.Delete(key)
	m.cache.Invalidate(key)

	// A delegate with its own cache (e.g. a built-in provider) would hand the rejected token back.
	if d, ok := m.delegate.(TokenManager); ok {
		d.Invalidate(request)
	}
}
func (m *DefaultTokenManager) CacheKeyFor(request TokenRequest) CacheKey {
	return m.delegate.CacheKeyFor(request)
}

// Close cancels background refreshes and closes the delegate.
func (m *DefaultTokenManager) Close() error {
	m.stop()
	return m.delegate.Close()
}

// --- Errors ---

// AuthError is a general-purpose auth error with an optional cause.
type AuthError struct {
	Message string
	Cause   error
}

func (e *AuthError) Error() string {
	switch {
	case e.Message != "" && e.Cause != nil:
		return e.Message + ": " + e.Cause.Error()
	case e.Message != "":
		return e.Message
	case e.Cause != nil:
		return e.Cause.Error()
	default:
		return "auth error"
	}
}
func (e *AuthError) Unwrap() error { return e.Cause }

// TokenRefreshError wraps errors returned during token refresh.
type TokenRefreshError struct{ Cause error }

func (e *TokenRefreshError) Error() string {
	if e.Cause != nil {
		return "token refresh failed: " + e.Cause.Error()
	}
	return "token refresh failed"
}
func (e *TokenRefreshError) Unwrap() error { return e.Cause }

// ProviderUnavailableError is returned when the underlying provider callback fails.
type ProviderUnavailableError struct{ Cause error }

func (e *ProviderUnavailableError) Error() string {
	if e.Cause != nil {
		return "provider unavailable: " + e.Cause.Error()
	}
	return "provider unavailable"
}
func (e *ProviderUnavailableError) Unwrap() error { return e.Cause }

// TokenExpiredError indicates the token has passed its expiry time.
type TokenExpiredError struct{}

func (e *TokenExpiredError) Error() string { return "token expired" }

// InvalidTokenError indicates a token that cannot be used.
type InvalidTokenError struct{}

func (e *InvalidTokenError) Error() string { return "invalid token" }

// --- Helpers ---

func stripeFor(key CacheKey) int {
	h := hashCacheKey(key)
	if h < 0 {
		h = -h
	}
	return h % lockStripes
}

func hashCacheKey(key CacheKey) int {
	s := key.Provider + "|" + key.Tenant + "|" + key.ClientID + "|" + key.Audience + "|" + key.Scopes
	h := 0
	for _, r := range s {
		h = 31*h + int(r)
	}
	return h
}

func joinScopes(scopes []string) string {
	if len(scopes) == 0 {
		return ""
	}
	out := scopes[0]
	for i := 1; i < len(scopes); i++ {
		out += " " + scopes[i]
	}
	return out
}

// Compile-time interface checks.
var (
	_ TokenProvider = (*UserTokenProvider)(nil)
	_ TokenProvider = (*StaticTokenProvider)(nil)
	_ TokenProvider = (*NoOpTokenProvider)(nil)
	_ TokenManager  = (*DefaultTokenManager)(nil)

	_ error = (*AuthError)(nil)
	_ error = (*TokenRefreshError)(nil)
	_ error = (*ProviderUnavailableError)(nil)
	_ error = (*TokenExpiredError)(nil)
	_ error = (*InvalidTokenError)(nil)

	_ = errors.New
)
