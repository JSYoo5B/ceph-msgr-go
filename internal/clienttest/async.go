package clienttest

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
