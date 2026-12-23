// Package lifecycle is the close state the query and ingest clients share.
//
//	Begin ──► call runs ──► release
//	  │            ▲
//	  │            └── Close cancels it (cause ErrClosed)
//	  └─ after Close: refused with ErrClosed
//
// Close releases the transport only if the SDK built it.
package lifecycle

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrClosed is the cause of a call refused or cancelled by Close.
var ErrClosed = errors.New("client is closed")

// State is one client's close state. Use New.
type State struct {
	closed atomic.Bool
	once   sync.Once
	base   context.Context
	cancel context.CancelFunc
	owned  bool
	// release is set before closed is, so a call ending after Close can read it.
	release func()
}

// New returns the state. owned: the SDK built the transport, so Close may release it.
func New(owned bool) *State {
	base, cancel := context.WithCancel(context.Background())

	return &State{base: base, cancel: cancel, owned: owned}
}

// Begin starts a call, or refuses with ErrClosed. The context ends with parent or with Close
// (cause ErrClosed). Call release when the call, or its stream, is over.
func (s *State) Begin(parent context.Context) (context.Context, context.CancelFunc, error) {
	if s.closed.Load() {
		return nil, nil, ErrClosed
	}

	ctx, cancel := context.WithCancelCause(parent)
	// A Close after the check has cancelled base, so AfterFunc fires at once.
	stop := context.AfterFunc(s.base, func() { cancel(ErrClosed) })

	return ctx, func() {
		stop()
		cancel(nil)
		// The connection of a call cancelled by Close is idle only now.
		if s.owned && s.closed.Load() {
			s.release()
		}
	}, nil
}

// Close refuses new calls and cancels those in flight. If owned, it calls release, which must be
// repeatable. Idempotent; safe from several goroutines.
func (s *State) Close(release func()) {
	s.once.Do(func() {
		s.release = release
		s.closed.Store(true)
		s.cancel()
		if s.owned {
			release()
			go settle(release)
		}
	})
}

const (
	settleTries = 5
	settleFirst = 20 * time.Millisecond
)

// settle repeats release: HTTP/2 forgets a cancelled stream a moment after the call returns, and
// a connection with a stream is not idle yet. Total wait: 620 ms.
func settle(release func()) {
	wait := settleFirst
	for range settleTries {
		time.Sleep(wait)
		release()
		wait *= 2
	}
}

// Closed reports whether ctx ended through Close.
func Closed(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), ErrClosed)
}
