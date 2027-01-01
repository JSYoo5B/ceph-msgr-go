package control_test

import (
	"crypto/sha256"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"sync"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// tellReplyGate withholds exactly one incoming Tell reply (type 98) on an
// uncompressed CRC connection: the reply whose transaction ID is the one that
// the selected command actually carried when it was written. The command is
// selected by the digests of its complete front and bulk data, on whichever
// subject connection it is first written. Every other frame, in both
// directions and on every connection, passes through unchanged.
//
// It is test-only instrumentation. It decodes frames given to net.Conn.Write
// and bytes returned by net.Conn.Read; it does not count server executions,
// and secure streams must never be passed to it.
type tellReplyGate struct {
	mu          sync.Mutex
	front, data [32]byte
	armed       bool
	bound       bool
	connection  uint64
	transaction uint64
	sequence    uint64
	holder      *tellReplyGateConn
	reply       tellHeldReply
	held        chan struct{}
	heldOnce    sync.Once
	err         error
}

// tellHeldReply identifies the withheld frame. No byte of it reached the
// reader of the gated connection.
type tellHeldReply struct {
	Connection  uint64 `json:"connection"`
	Type        uint16 `json:"type"`
	Transaction uint64 `json:"transaction"`
	Sequence    uint64 `json:"sequence"`
	FrameBytes  int    `json:"frame_bytes"`
}

func newTellReplyGate() *tellReplyGate { return &tellReplyGate{held: make(chan struct{})} }

// arm selects the one command whose reply is withheld. Only the first write of
// that exact command binds; a later identical write never rebinds the gate.
func (g *tellReplyGate) arm(front, data []byte) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.front, g.data, g.armed = sha256.Sum256(front), sha256.Sum256(data), true
}

func (g *tellReplyGate) fail(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.err == nil {
		g.err = err
	}
}

// binding returns the connection and transaction the gate is bound to.
func (g *tellReplyGate) binding() (connection, transaction, sequence uint64, bound bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.connection, g.transaction, g.sequence, g.bound
}

func (g *tellReplyGate) heldReply() (tellHeldReply, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.reply, g.err
}

// closeHeld ends only the connection whose reply is withheld.
func (g *tellReplyGate) closeHeld() error {
	g.mu.Lock()
	holder := g.holder
	g.mu.Unlock()
	if holder == nil {
		return errors.New("the Tell reply gate holds no connection")
	}
	return holder.Close()
}

func (g *tellReplyGate) bind(c *tellReplyGateConn, message message.Message) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.armed || g.bound || message.Type != ceph.TellCommandMessage ||
		sha256.Sum256(message.Front) != g.front || sha256.Sum256(message.Data) != g.data {
		return
	}
	g.bound, g.connection, g.transaction, g.sequence, g.holder = true, c.connection, message.Transaction, message.Sequence, c
}

func (g *tellReplyGate) withholds(c *tellReplyGateConn, message message.Message, frameBytes int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.bound || g.holder != c || message.Type != ceph.TellCommandReplyMessage || message.Transaction != g.transaction {
		return false
	}
	g.reply = tellHeldReply{c.connection, message.Type, message.Transaction, message.Sequence, frameBytes}
	return true
}

type tellReplyGateConn struct {
	net.Conn
	connection uint64
}

func newTellReplyGateConn(conn net.Conn, gate *tellReplyGate, connection uint64) *tellReplyGateConn {
	c := &tellReplyGateConn{connection: connection}
	c.Conn = testcluster.NewCRCReplyConn(conn, testcluster.CRCReplyHooks{
		Written:  func(m message.Message, _ int) { gate.bind(c, m) },
		Withhold: func(m message.Message, n int) bool { return gate.withholds(c, m, n) },
		Held:     func() { gate.heldOnce.Do(func() { close(gate.held) }) },
		Fail:     gate.fail,
	})
	return c
}

// paddedReplyGate is the gate for streams that cannot be decoded (secure
// modes). It binds to the first write of at least threshold bytes to a selected
// peer and, from before that write leaves, withholds every byte received on
// that one connection, so no reply to the padded command can reach its reader.
// Later large writes, on any connection, never rebind it.
//
// It identifies no frame: it cannot show which message a write carried, that a
// reply arrived, or a transaction ID. The padded command must be the only
// write of that size to a selected peer; the test checks that separately.
type paddedReplyGate struct {
	mu         sync.Mutex
	threshold  int
	selects    func(peer string) bool
	bound      bool
	connection uint64
	peer       string
	holder     *paddedReplyGateConn
	// armed is closed when the gate binds.
	armed chan struct{}
	// received is closed when bytes arrived on the bound connection after the
	// binding and were withheld. They are not attributable to any message.
	received     chan struct{}
	receivedOnce sync.Once
}

func newPaddedReplyGate(threshold int, selects func(peer string) bool) *paddedReplyGate {
	return &paddedReplyGate{threshold: threshold, selects: selects, armed: make(chan struct{}), received: make(chan struct{})}
}

type paddedReplyGateConn struct {
	*testcluster.LostReplyConn
	gate       *paddedReplyGate
	connection uint64
	peer       string
	closeOnce  sync.Once
	closeErr   error
}

// Close closes the wrapped connection once and gives every caller that
// result, for the reason given at testcluster.NewCRCReplyConn.
func (c *paddedReplyGateConn) Close() error {
	c.closeOnce.Do(func() { c.closeErr = c.LostReplyConn.Close() })
	return c.closeErr
}

func (g *paddedReplyGate) wrap(conn net.Conn, connection uint64, peer string) *paddedReplyGateConn {
	lost := &testcluster.LostReplyConn{Conn: conn, Armed: &atomic.Bool{}, Closed: make(chan struct{}),
		SignalBlocked: func() { g.receivedOnce.Do(func() { close(g.received) }) }}
	return &paddedReplyGateConn{LostReplyConn: lost, gate: g, connection: connection, peer: peer}
}

func (c *paddedReplyGateConn) Write(p []byte) (int, error) {
	if g := c.gate; len(p) >= g.threshold && g.selects(c.peer) {
		g.mu.Lock()
		if !g.bound {
			// Arm before the bytes leave, so a reply cannot pass first.
			g.bound, g.connection, g.peer, g.holder = true, c.connection, c.peer, c
			c.Armed.Store(true)
			close(g.armed)
		}
		g.mu.Unlock()
	}
	return c.LostReplyConn.Write(p)
}

// binding returns the connection and peer whose received bytes are withheld.
func (g *paddedReplyGate) binding() (connection uint64, peer string, bound bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.connection, g.peer, g.bound
}

// closeHeld ends only the connection whose received bytes are withheld.
func (g *paddedReplyGate) closeHeld() error {
	g.mu.Lock()
	holder := g.holder
	g.mu.Unlock()
	if holder == nil {
		return errors.New("the padded reply gate holds no connection")
	}
	return holder.Close()
}
