// Package payload shares an admission charge between a client operation,
// its ordered writer and any retained retransmission.
package payload

import (
	"context"
	"sync/atomic"
)

// Lease counts live owners of one reservation. A nil lease is unmetered.
type Lease struct {
	refs    atomic.Int64
	release func()
}

// New returns the initial reference. release must not call session methods.
func New(release func()) *Lease {
	l := &Lease{release: release}
	l.refs.Store(1)
	return l
}

// Hold acquires another reference while the caller owns a live one.
func (l *Lease) Hold() *Lease {
	if l != nil {
		l.refs.Add(1)
	}
	return l
}

// Release drops one reference and restores capacity on the last drop.
func (l *Lease) Release() {
	if l != nil && l.refs.Add(-1) == 0 {
		l.release()
	}
}

type key struct{}

// Context carries a borrowed reference to the session admission boundary.
func (l *Lease) Context(ctx context.Context) context.Context {
	if l == nil {
		return ctx
	}
	return context.WithValue(ctx, key{}, l)
}

// From borrows the operation's lease for the duration of admission.
func From(ctx context.Context) *Lease {
	l, _ := ctx.Value(key{}).(*Lease)
	return l
}
