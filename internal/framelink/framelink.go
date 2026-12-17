// Package framelink gives tests the frame reader and
// writer of an established messenger.Transport. The messenger package keeps
// them out of its exported API, because their types belong to the internal
// frame layer, and installs the accessor from its package initialization.
package framelink

import "github.com/JSYoo5B/ceph-msgr-go/internal/transport"

var frames func(any) (*transport.Reader, *transport.Writer)

// Install sets the accessor. messenger calls it once from its package
// initialization, before any transport exists; it is not safe to call
// concurrently with Reader or Writer.
func Install(f func(any) (*transport.Reader, *transport.Writer)) { frames = f }

// Reader returns the frame reader of t, which must be a *messenger.Transport.
// It panics for a different argument type.
// Like the transport's other state, it belongs to the transport's owner.
func Reader(t any) *transport.Reader {
	r, _ := frames(t)
	return r
}

// Writer returns the frame writer of t, which must be a *messenger.Transport.
// It panics for a different argument type.
// Like the transport's other state, it belongs to the transport's owner.
func Writer(t any) *transport.Writer {
	_, w := frames(t)
	return w
}
