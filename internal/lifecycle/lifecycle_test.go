package lifecycle

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestCloseCancelsCallsInFlight(t *testing.T) {
	s := New(true)
	ctx, release, err := s.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	s.Close(func() {})

	<-ctx.Done()
	if !Closed(ctx) {
		t.Fatalf("cause = %v, want ErrClosed", context.Cause(ctx))
	}
}

func TestBeginAfterCloseIsRefused(t *testing.T) {
	s := New(true)
	s.Close(func() {})

	if _, _, err := s.Begin(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
}

func TestCallerCancellationIsNotClosed(t *testing.T) {
	s := New(true)
	parent, cancel := context.WithCancel(context.Background())
	ctx, release, _ := s.Begin(parent)
	defer release()

	cancel()

	<-ctx.Done()
	if Closed(ctx) {
		t.Fatal("the caller's own cancellation reads as a closed client")
	}
}

func TestReleaseRunsOnlyForAnOwnedTransport(t *testing.T) {
	for _, owned := range []bool{true, false} {
		var calls atomic.Int32
		s := New(owned)
		s.Close(func() { calls.Add(1) })
		s.Close(func() { calls.Add(1) })

		if got := calls.Load() > 0; got != owned {
			t.Fatalf("owned=%v: release ran = %v", owned, got)
		}
	}
}
