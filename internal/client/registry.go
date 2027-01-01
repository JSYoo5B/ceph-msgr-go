package client

import (
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"iter"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Hooks are the callbacks through which state kept beside the core (a MON
// watch, or a kind of child connection) follows the MON session, the
// authenticated identity and the lifetime of the core. Every field is
// optional. The core calls the hooks of every registered kind in
// registration order. A hook whose name ends in Locked runs with Core.Mu held
// and must not take it or call code that may block or invoke caller code;
// the others run without Core.Mu.
type Hooks struct {
	// MonTypes lists the MON subscription message types HandleMon receives.
	// Before a MON session is admitted the core drops them; afterwards the
	// session reader passes each to HandleMon, whose error fails the session.
	MonTypes  []uint16
	HandleMon func(source *messenger.Session, m message.Message) error

	// SourceFailed gives the fatal cause of a failed MON session to what was
	// registered on it, before a replacement makes its delayed onClose stale.
	SourceFailed func(source *messenger.Session, err error)
	// SourceClosedLocked forgets state kept for a closed MON session.
	SourceClosedLocked func(source *messenger.Session)
	// ResetSourcesLocked makes every registration follow the next admitted
	// MON session, including when the current one is restored.
	ResetSourcesLocked func()

	// SettleSources runs before an explicit authentication rejection is
	// recorded, so that a failure of an observed MON session that is still
	// being delivered keeps its own cause.
	SettleSources func()
	// AuthRejectedLocked records an explicit authentication rejection as the
	// terminal cause and returns what to run after Core.Mu is released.
	AuthRejectedLocked func(err error) func()
	// ClosingLocked records Close, whose cause is closed, and returns what to
	// run after Core.Mu is released.
	ClosingLocked func(closed error) func()
	// IdentityChangedLocked runs when a MON admission changes the
	// authenticated GlobalID. It retires the sessions that authenticated as
	// the previous identity and returns the function that fails them after
	// Core.Mu is released.
	IdentityChangedLocked func() func()
}

// Kind names one kind of state that packages of this module keep per core,
// such as the OSD connections of a client. Declare one package-level Kind
// per state type with NewKind.
type Kind[T any] struct{ name string }

// NewKind returns a new kind; name only documents it.
func NewKind[T any](name string) *Kind[T] { return &Kind[T]{name: name} }

// Of returns c's state of kind k. The first call creates it with init and
// registers the hooks init returns. Of may run with or without Core.Mu held;
// init must not take Core.Mu or block.
func (k *Kind[T]) Of(c *Core, init func() (*T, Hooks)) *T {
	c.kindsMu.Lock()
	defer c.kindsMu.Unlock()
	if v, ok := c.kinds[k]; ok {
		return v.(*T)
	}
	v, hooks := init()
	if c.kinds == nil {
		c.kinds = make(map[any]any)
	}
	c.kinds[k] = v
	c.hooks = append(c.hooks, hooks)
	return v
}

// registered returns the hooks of every registered kind in registration order.
func (c *Core) registered() []Hooks {
	c.kindsMu.Lock()
	defer c.kindsMu.Unlock()
	return c.hooks[:len(c.hooks):len(c.hooks)]
}

// monHandler returns the registered handler of a MON subscription type.
func (c *Core) monHandler(t uint16) func(*messenger.Session, message.Message) error {
	for _, h := range c.registered() {
		if h.HandleMon != nil && slices.Contains(h.MonTypes, t) {
			return h.HandleMon
		}
	}
	return nil
}

// Registry holds the live child connections of one kind, keyed by K, in that
// kind's state: the map that replaces a per-kind field of the owner, and a
// per-kind generation that identifies each connection locally. A child
// derives its context from Core.Ctx and attaches its sessions with
// Core.Attach, so Close reaches it; the kind's IdentityChangedLocked hook
// retires its sessions on an identity change. Every method needs Core.Mu
// held. The zero value is empty.
type Registry[K comparable, V comparable] struct {
	// Generation is the last generation NextGeneration issued.
	Generation uint64
	items      map[K]V
}

// Get returns the child registered under k, or the zero V.
func (r *Registry[K, V]) Get(k K) V { return r.items[k] }

// Put registers v under k, replacing any earlier child.
func (r *Registry[K, V]) Put(k K, v V) {
	if r.items == nil {
		r.items = make(map[K]V)
	}
	r.items[k] = v
}

// Release removes k only while it still names v, so a stale child never
// removes its replacement. It reports whether it removed v.
func (r *Registry[K, V]) Release(k K, v V) bool {
	if held, ok := r.items[k]; !ok || held != v {
		return false
	}
	delete(r.items, k)
	return true
}

// Len returns the number of registered children.
func (r *Registry[K, V]) Len() int { return len(r.items) }

// All iterates the registered children in no particular order.
func (r *Registry[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		for k, v := range r.items {
			if !yield(k, v) {
				return
			}
		}
	}
}

// TargetHooks retires every established session under Mu when the client
// identity changes, then fails them outside Mu so callbacks can take it.
func (r *Registry[K, V]) TargetHooks(session func(V) *messenger.Session, cause error) Hooks {
	return Hooks{IdentityChangedLocked: func() func() {
		var retired []*messenger.Session
		for _, conn := range r.items {
			if s := session(conn); s != nil {
				s.Retire()
				retired = append(retired, s)
			}
		}
		return func() {
			for _, s := range retired {
				s.Fail(cause)
			}
		}
	}}
}

// NextGeneration issues the next generation. It returns false, issuing
// nothing, once generations are exhausted.
func (r *Registry[K, V]) NextGeneration() (uint64, bool) {
	if r.Generation == ^uint64(0) {
		return 0, false
	}
	r.Generation++
	return r.Generation, true
}
