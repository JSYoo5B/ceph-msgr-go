package integration_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// commandHold observes the connections one test client dials to one daemon
// and can withhold what the client would receive on them. It is test-only and
// decodes nothing, so it works the same in CRC and secure mode and identifies
// no frame: not the message a write carried, not a transaction and not a
// reply.
//
// Two ways start the hold. armOnWrite: the first write of at least threshold
// bytes binds its connection before the bytes leave; the caller makes its
// subject command the only write of that size. holdNow: every selected
// connection is held from that call on. A held connection parks the result of
// each Read, received bytes and errors alike, so its session learns neither of
// a reply nor of the end of the peer. release returns the parked result
// unchanged; closing the connection ends the parked Read with net.ErrClosed.
type commandHold struct {
	selects   func(endpoint string) bool
	threshold int

	mu       sync.Mutex
	armed    bool
	all      bool
	holder   *commandHoldConn
	dials    int
	large    int
	returned int
	complete int
	released bool
	lost     []error

	// bound is closed when a write binds the hold; withheld when a held Read
	// returned from the peer and was parked, bytes or the end of the peer
	// alike; received only when such a parked Read carried at least one
	// byte, so that an empty end of the peer is never taken for bytes that
	// arrived from a live peer; wrote when a write of at least
	// threshold bytes on a held connection returned, with or without an
	// error; closed when a selected connection was closed.
	bound, withheld, received, wrote, closed, release chan struct{}
	once                                              struct{ bound, withheld, received, wrote, closed, release sync.Once }
}

func newCommandHold(threshold int, selects func(endpoint string) bool) *commandHold {
	return &commandHold{selects: selects, threshold: threshold, bound: make(chan struct{}), withheld: make(chan struct{}),
		received: make(chan struct{}), wrote: make(chan struct{}), closed: make(chan struct{}), release: make(chan struct{})}
}

// daemonEndpoint reports whether a dialed "<ip>:<port>" is the endpoint of a
// "v2:<ip>:<port>/<nonce>" daemon address.
func daemonEndpoint(address string) func(string) bool {
	target, _, _ := strings.Cut(strings.TrimPrefix(address, "v2:"), "/")
	want, wantErr := netip.ParseAddrPort(target)
	return func(endpoint string) bool {
		got, err := netip.ParseAddrPort(endpoint)
		return err == nil && wantErr == nil && got.Port() == want.Port() && got.Addr().Unmap() == want.Addr().Unmap()
	}
}

// dialer wraps every selected connection of a client.
func (h *commandHold) dialer(dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err != nil || !h.selects(endpoint) {
			return conn, err
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		h.dials++
		return &commandHoldConn{Conn: conn, hold: h, index: h.dials, done: make(chan struct{})}, nil
	}
}

func (h *commandHold) armOnWrite() { h.mu.Lock(); h.armed = true; h.mu.Unlock() }
func (h *commandHold) holdNow()    { h.mu.Lock(); h.all = true; h.mu.Unlock() }

// releaseHeld lets every parked and later Read return what the peer gave.
func (h *commandHold) releaseHeld() {
	h.mu.Lock()
	h.released = true
	h.mu.Unlock()
	h.once.release.Do(func() { close(h.release) })
}

// counts returns the selected dials, the writes of at least threshold bytes
// on them and the dial index of the connection a write bound (0: none).
func (h *commandHold) counts() (dials, large, boundConnection int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.holder != nil {
		boundConnection = h.holder.index
	}
	return h.dials, h.large, boundConnection
}

// completeWrites returns how many of the returned writes of at least threshold
// bytes accepted every byte without an error. A short or failed write is
// counted as issued and returned but not as complete, so only this count
// shows that a padded command left the client in full.
func (h *commandHold) completeWrites() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.complete
}

// awaitReturned waits until want writes of at least threshold bytes on
// selected connections have returned, held or not, and reports the count.
func (h *commandHold) awaitReturned(ctx context.Context, want int) int {
	for {
		h.mu.Lock()
		returned := h.returned
		h.mu.Unlock()
		if returned >= want {
			return returned
		}
		select {
		case <-ctx.Done():
			return returned
		case <-time.After(time.Millisecond):
		}
	}
}

func (h *commandHold) holds(c *commandHoldConn) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.released && (h.all || h.holder == c)
}

type commandHoldConn struct {
	net.Conn
	hold      *commandHold
	index     int
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func (c *commandHoldConn) Write(p []byte) (int, error) {
	h := c.hold
	h.mu.Lock()
	large := len(p) >= h.threshold
	if large {
		h.large++
		if h.armed && h.holder == nil {
			// Bind before the bytes leave, so a reply cannot pass first.
			h.holder = c
			h.once.bound.Do(func() { close(h.bound) })
		}
	}
	h.mu.Unlock()
	n, err := c.Conn.Write(p)
	c.observe(err)
	if large {
		h.mu.Lock()
		h.returned++
		if n == len(p) && err == nil {
			h.complete++
		}
		h.mu.Unlock()
		if h.holds(c) {
			h.once.wrote.Do(func() { close(h.wrote) })
		}
	}
	return n, err
}

func (c *commandHoldConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.observe(err)
	if (n > 0 || err != nil) && c.hold.holds(c) {
		c.hold.once.withheld.Do(func() { close(c.hold.withheld) })
		if n > 0 {
			c.hold.once.received.Do(func() { close(c.hold.received) })
		}
		select {
		case <-c.hold.release:
		case <-c.done:
			return 0, net.ErrClosed
		}
	}
	return n, err
}

// Close closes the connection once and gives every caller that result. A
// session closes its connection only after it recorded its terminal cause,
// so the closed signal means that the session of a selected connection has
// ended, held or not.
func (c *commandHoldConn) Close() error {
	c.closeOnce.Do(func() {
		// done first: an I/O error that the close itself causes is not the
		// loss of the transport.
		close(c.done)
		c.closeErr = c.Conn.Close()
		c.hold.once.closed.Do(func() { close(c.hold.closed) })
	})
	return c.closeErr
}

// observe records every error that a Read or Write of a selected connection
// returned before the client closed that connection, other than an expired
// deadline: the errors with which the transport was lost, as the session met
// them at the connection. A reader and a writer may each meet one, and the
// session records whichever it handled first.
func (c *commandHoldConn) observe(err error) {
	if err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		return
	}
	select {
	case <-c.done:
		return
	default:
	}
	c.hold.mu.Lock()
	c.hold.lost = append(c.hold.lost, err)
	c.hold.mu.Unlock()
}

// transportLoss returns the errors recorded by observe.
func (h *commandHold) transportLoss() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]error(nil), h.lost...)
}

// endedWithSessionCause reports whether a known-unsent command failure
// carries the terminal cause of its ended session: one of the errors the
// hold saw the transport end with. Any other known-unsent error, such as a
// target or argument refusal, is not that cause.
//
// It decides nothing about a keepalive timeout. A session keeps the first
// cause it is failed with, and its keepalive loop runs beside its reader, so
// a session may end with ErrKeepaliveTimeout although its connection had
// already returned an error. The recorded errors cannot tell that case from
// a lost cause; a caller therefore gives its client a keepalive that cannot
// expire within the test, which leaves the transport as the only source of
// the terminal cause.
func endedWithSessionCause(err error, transportLoss []error) bool {
	if err == nil {
		return false
	}
	for _, loss := range transportLoss {
		if errors.Is(err, loss) {
			return true
		}
	}
	return false
}

// knownUnsent reports a command failure that is neither an unknown outcome
// nor a completed daemon reply.
func knownUnsent(result ceph.Result, err error) bool {
	return err != nil && !errors.As(err, new(*messenger.OutcomeUnknownError)) && !errors.As(err, new(*ceph.CommandError)) &&
		result.Code == 0 && result.Message == "" && len(result.Data) == 0
}

// otherIncarnation returns a "v2:<ip>:<port>/<nonce>" daemon address with
// another nonce: the same endpoint, as a stale target names it after the
// daemon there restarted.
func otherIncarnation(t *testing.T, address string) string {
	t.Helper()
	i := strings.LastIndexByte(address, '/')
	if i < 0 {
		t.Fatal("daemon address lacks a nonce", address)
	}
	nonce, err := strconv.ParseUint(address[i+1:], 10, 32)
	if err != nil {
		t.Fatal("daemon address nonce", address, err)
	}
	return fmt.Sprintf("%s/%d", address[:i], uint32(nonce)^1)
}

// refusedBeforeSubmission reports an open or command failure that no daemon
// answered and that carries no uncertainty: neither an unknown outcome, a
// server reply nor the caller's own Close.
func refusedBeforeSubmission(err error) bool {
	return err != nil && !errors.As(err, new(*messenger.OutcomeUnknownError)) && !errors.As(err, new(*ceph.CommandError)) && !errors.Is(err, messenger.ErrClosed)
}

// unknownOutcome reports an unknown outcome without any server result.
func unknownOutcome(result ceph.Result, err error) bool {
	return errors.As(err, new(*messenger.OutcomeUnknownError)) && result.Code == 0 && result.Message == "" && len(result.Data) == 0
}

// shortWriteConn accepts at most accept bytes of a write (all of them when
// accept is negative) and returns err with the count.
type shortWriteConn struct {
	net.Conn
	accept int
	err    error
}

func (c shortWriteConn) Write(p []byte) (int, error) {
	if c.accept >= 0 && c.accept < len(p) {
		return c.accept, c.err
	}
	return len(p), c.err
}
