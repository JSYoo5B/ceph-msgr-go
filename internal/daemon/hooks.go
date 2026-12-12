package daemon

import "context"

// Hooks are the test seams of a daemon core, carried by the context its
// role's Dial receives; a context without them leaves every seam unset.
type Hooks struct {
	// BeforeRotatingPublish runs after a rotating reply verified and before
	// its publication check, outside the daemon lock.
	BeforeRotatingPublish func(generation uint64)
	// BeforeSessionClosed runs in a MON session's close callback, after the
	// session made Done observable and before the daemon settles its cause.
	BeforeSessionClosed func(generation uint64)
	// AfterListenerPublished runs in mgr.Daemon.Listen once the daemon
	// published the listener (its *presence.Listener), before Listen
	// returns.
	AfterListenerPublished func(listener any)
	// CloseRecorded runs in Close once the closed state is recorded, before
	// any session is failed.
	CloseRecorded func()
	// PendingSends is set by the daemon that took these hooks: it reports
	// how many MON sends are registered and not yet ended.
	PendingSends func() int
}

type hooksKey struct{}

// WithHooks returns ctx carrying h.
func WithHooks(ctx context.Context, h *Hooks) context.Context {
	return context.WithValue(ctx, hooksKey{}, h)
}

// HooksFrom returns the hooks ctx carries, or nil.
func HooksFrom(ctx context.Context) *Hooks {
	h, _ := ctx.Value(hooksKey{}).(*Hooks)
	return h
}
