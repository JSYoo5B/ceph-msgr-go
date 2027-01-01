package clienttest

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
)

// Result is the outcome of a call that Go ran.
type Result[T any] struct {
	Value T
	Err   error
}

// Go runs f in a new goroutine and delivers its outcome on the returned
// channel, which has room for it, so a test can act as the peer while the
// call is in progress.
func Go[T any](f func() (T, error)) <-chan Result[T] {
	done := make(chan Result[T], 1)
	go func() {
		v, err := f()
		done <- Result[T]{v, err}
	}()
	return done
}

// Receive waits for one result, including after cancellation of the call's
// own context. A missing result must fail at the caller, not the package timeout.
func Receive[T any](t testing.TB, result <-chan T) T {
	t.Helper()
	return peertest.Receive(t, result)
}
