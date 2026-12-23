package auth

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingProvider returns tokens living lifetime, or fails when fail is set. A non-nil gate holds each call until it
// is closed.
type countingProvider struct {
	calls    atomic.Int32
	lifetime time.Duration
	delay    time.Duration
	fail     bool
	gate     chan struct{}

	invalidated atomic.Int32
}

func (p *countingProvider) GetToken(ctx context.Context, _ TokenRequest) (AccessToken, error) {
	p.calls.Add(1)
	select {
	case <-time.After(p.delay):
	case <-ctx.Done():
		return AccessToken{}, ctx.Err()
	}

	if p.gate != nil {
		select {
		case <-p.gate:
		case <-ctx.Done():
			return AccessToken{}, ctx.Err()
		}
	}

	if p.fail {
		return AccessToken{}, errors.New("idp down")
	}
	exp := time.Now().Add(p.lifetime)
	return AccessToken{Token: "t", ExpiresAt: &exp}, nil
}

func (p *countingProvider) CacheKeyFor(TokenRequest) CacheKey { return CacheKey{Provider: "counting"} }
func (p *countingProvider) Close() error                      { return nil }
func (p *countingProvider) Invalidate(TokenRequest)           { p.invalidated.Add(1) }

// AUTH-7: 300 calls on a cold cache call the provider once.
func TestColdCacheCallsTheProviderOnce(t *testing.T) {
	p := &countingProvider{lifetime: time.Hour, delay: 50 * time.Millisecond}
	m := NewDefaultTokenManager(p, NewInMemoryTokenCache())
	defer func() { _ = m.Close() }()

	var wg sync.WaitGroup
	for range 300 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.GetToken(context.Background(), TokenRequest{}); err != nil {
				t.Errorf("GetToken: %v", err)
			}
		}()
	}
	wg.Wait()

	if got := p.calls.Load(); got != 1 {
		t.Errorf("300 calls on a cold cache made %d provider calls, want 1", got)
	}
}

// AUTH-8: 300 calls in the refresh window are all served the cached token while one refresh is still running. One
// refresh is the stripe lock and the refreshing map together; each alone keeps the count at one, so neither is pinned
// alone.
func TestRefreshWindowCallsDoNotWaitForTheRefresh(t *testing.T) {
	p := &countingProvider{lifetime: time.Hour, gate: make(chan struct{})}
	cache := NewInMemoryTokenCache()
	exp := time.Now().Add(4 * time.Minute) // inside RefreshWindow, outside the skew
	cache.Put(p.CacheKeyFor(TokenRequest{}), AccessToken{Token: "old", ExpiresAt: &exp})
	m := NewDefaultTokenManager(p, cache)
	defer func() { _ = m.Close() }()
	t.Cleanup(func() { close(p.gate) }) // lets a refresh that is still held go, even when the test fails

	var wg sync.WaitGroup
	var served atomic.Int32
	for range 300 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if tok, err := m.GetToken(context.Background(), TokenRequest{}); err == nil && tok.Token == "old" {
				served.Add(1)
			}
		}()
	}
	// The gate is closed: a call that waited for the refresh would not return.
	returned := make(chan struct{})
	go func() {
		wg.Wait()
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(10 * time.Second):
		t.Fatal("calls in the refresh window are waiting for the refresh")
	}
	if got := served.Load(); got != 300 {
		t.Errorf("%d of 300 calls were served the cached token, want all", got)
	}

	// The one refresh starts in the background and is held at the gate.
	for deadline := time.Now().Add(5 * time.Second); p.calls.Load() == 0 && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // a second refresh would have started by now
	if got := p.calls.Load(); got != 1 {
		t.Errorf("300 calls in the refresh window made %d refreshes, want 1", got)
	}
}

func TestRefreshPoint(t *testing.T) {
	now := time.Now()
	cases := map[string]struct {
		lifetime time.Duration
		want     time.Duration
	}{
		"1 h: 5 min before expiry":      {time.Hour, 55 * time.Minute},
		"10 min: 5 min before expiry":   {10 * time.Minute, 5 * time.Minute},
		"7 min: halfway, after 2.5 min": {7 * time.Minute, 150 * time.Second},
		"300 s: halfway, after 90 s":    {300 * time.Second, 90 * time.Second},
		"122 s: halfway, after 1 s":     {122 * time.Second, time.Second},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			exp := now.Add(c.lifetime)
			at, ok := refreshPoint(now, AccessToken{ExpiresAt: &exp})
			if !ok {
				t.Fatal("no refresh point")
			}
			if got := at.Sub(now); got != c.want {
				t.Errorf("refresh after %v, want %v", got, c.want)
			}
		})
	}

	if _, ok := refreshPoint(now, AccessToken{}); ok {
		t.Error("a non-expiring token must have no refresh point")
	}
}

// A 300 s token is not refreshed on every call.
func TestShortLivedTokenIsNotRefetchedPerCall(t *testing.T) {
	p := &countingProvider{lifetime: 300 * time.Second}
	m := NewDefaultTokenManager(p, NewInMemoryTokenCache())

	for range 100 {
		if _, err := m.GetToken(context.Background(), TokenRequest{}); err != nil {
			t.Fatalf("GetToken: %v", err)
		}
	}
	time.Sleep(50 * time.Millisecond)

	if got := p.calls.Load(); got != 1 {
		t.Errorf("100 GetToken made %d fetches, want 1", got)
	}
}

// Due tokens start one background refresh, and a failed one backs off.
func TestBackgroundRefreshIsSingleFlightWithBackoff(t *testing.T) {
	p := &countingProvider{fail: true, delay: 20 * time.Millisecond}
	cache := NewInMemoryTokenCache()
	exp := time.Now().Add(4 * time.Minute) // inside RefreshWindow, outside the skew
	cache.Put(p.CacheKeyFor(TokenRequest{}), AccessToken{Token: "t", ExpiresAt: &exp})
	m := NewDefaultTokenManager(p, cache)

	for range 50 {
		if _, err := m.GetToken(context.Background(), TokenRequest{}); err != nil {
			t.Fatalf("GetToken: %v", err)
		}
	}
	time.Sleep(100 * time.Millisecond)

	for range 50 {
		if _, err := m.GetToken(context.Background(), TokenRequest{}); err != nil {
			t.Fatalf("GetToken: %v", err)
		}
	}
	time.Sleep(100 * time.Millisecond)

	if got := p.calls.Load(); got != 1 {
		t.Errorf("100 calls on a due token made %d refresh attempts, want 1", got)
	}
}

// A hung provider must not hold the key's lock forever: a background refresh has a deadline.
func TestBackgroundRefreshGivesUp(t *testing.T) {
	p := &countingProvider{lifetime: time.Hour, delay: time.Hour}
	cache := NewInMemoryTokenCache()
	key := p.CacheKeyFor(TokenRequest{})
	exp := time.Now().Add(4 * time.Minute) // inside RefreshWindow, outside the skew
	cache.Put(key, AccessToken{Token: "t", ExpiresAt: &exp})
	m := NewDefaultTokenManager(p, cache)
	defer func() { _ = m.Close() }()
	m.refreshTimeout = 50 * time.Millisecond

	if _, err := m.GetToken(context.Background(), TokenRequest{}); err != nil {
		t.Fatalf("GetToken: %v", err)
	}

	lock := m.locks[stripeFor(key)]
	deadline := time.Now().Add(time.Second)
	for {
		select {
		case lock <- struct{}{}:
			<-lock
			if _, busy := m.refreshing.Load(key); !busy && p.calls.Load() == 1 {
				return
			}
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the background refresh still holds the lock after 1 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A caller waiting for another caller's fetch keeps its own deadline.
func TestWaiterKeepsItsDeadline(t *testing.T) {
	p := &countingProvider{lifetime: time.Hour, delay: 2 * time.Second}
	m := NewDefaultTokenManager(p, NewInMemoryTokenCache())

	go func() { _, _ = m.GetToken(context.Background(), TokenRequest{}) }()
	time.Sleep(50 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := m.GetToken(ctx, TokenRequest{})

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want context.DeadlineExceeded", err)
	}
	if waited := time.Since(start); waited > time.Second {
		t.Errorf("waited %v past a 100 ms deadline", waited)
	}
}

// Invalidate reaches a delegate with its own cache, which would hand the rejected token back.
func TestInvalidateReachesCachingDelegate(t *testing.T) {
	p := &countingProvider{lifetime: time.Hour}
	m := NewDefaultTokenManager(p, NewInMemoryTokenCache())

	m.Invalidate(TokenRequest{})

	if got := p.invalidated.Load(); got != 1 {
		t.Errorf("delegate Invalidate calls = %d, want 1", got)
	}
}
