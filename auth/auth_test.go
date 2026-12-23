package auth

import (
	"errors"
	"testing"
)

func TestAuthError_Error(t *testing.T) {
	cause := errors.New("boom")

	if got, want := (&AuthError{Message: "explicit"}).Error(), "explicit"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if got, want := (&AuthError{Cause: cause}).Error(), "boom"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if got, want := (&AuthError{Message: "explicit", Cause: cause}).Error(), "explicit: boom"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if got, want := (&AuthError{}).Error(), "auth error"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestTokenRefreshError_Error(t *testing.T) {
	cause := errors.New("boom")

	e := &TokenRefreshError{Cause: cause}
	if got, want := e.Error(), "token refresh failed: boom"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(e, cause) {
		t.Error("expected errors.Is to unwrap to cause")
	}

	noCause := &TokenRefreshError{}
	if got, want := noCause.Error(), "token refresh failed"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if errors.Is(noCause, cause) {
		t.Error("expected errors.Is on a nil-cause error not to match an unrelated error")
	}
}

func TestProviderUnavailableError_Error(t *testing.T) {
	cause := errors.New("boom")

	e := &ProviderUnavailableError{Cause: cause}
	if got, want := e.Error(), "provider unavailable: boom"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(e, cause) {
		t.Error("expected errors.Is to unwrap to cause")
	}

	noCause := &ProviderUnavailableError{}
	if got, want := noCause.Error(), "provider unavailable"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if errors.Is(noCause, cause) {
		t.Error("expected errors.Is on a nil-cause error not to match an unrelated error")
	}
}

// TestNestedCause_Error covers the production shape where DefaultTokenManager wraps a
// provider's ProviderUnavailableError in a TokenRefreshError.
func TestNestedCause_Error(t *testing.T) {
	root := errors.New("boom")
	inner := &ProviderUnavailableError{Cause: root}
	outer := &TokenRefreshError{Cause: inner}

	if got, want := outer.Error(), "token refresh failed: provider unavailable: boom"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}

	var unavailable *ProviderUnavailableError
	if !errors.As(outer, &unavailable) {
		t.Fatal("expected errors.As to find the inner *ProviderUnavailableError through two levels of Unwrap()")
	}
	if !errors.Is(outer, root) {
		t.Error("expected errors.Is to reach the root cause through two levels of Unwrap()")
	}
}
