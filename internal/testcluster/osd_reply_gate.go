package testcluster

import (
	"bytes"
	"errors"
	"net"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// OSDReplyGate is a development-only fault for one object request of one
// test client. It wraps every connection the client dials to the selected
// OSD and withholds the reply to one request, in one of two modes.
//
// Decoded mode (uncompressed CRC connections only): the request is selected
// by a marker, a byte string that only its payload contains. When a complete
// MOSDOp frame with the marker is first written after Arm, the gate binds to
// that connection and to the transaction ID in the frame, before the bytes
// leave. On the read side it decodes the stream from the banner on and
// releases complete frames only. The MOSDOpReply frame with the bound
// transaction on the bound connection is held: no byte of it reaches the
// reader, and neither does any later byte of that connection, because the
// stream is ordered. Every frame before it is delivered first. The gate also
// counts every written MOSDOp frame that carries the marker, on every wrapped
// connection, bound or not: that is the transmission count of the request.
//
// Undecoded mode (secure connections, whose frames a wrapper cannot read):
// the gate binds to the first write of at least Threshold bytes after Arm
// and, from before that write leaves, withholds every byte received on that
// connection. It identifies no frame: not the message a write carried, not a
// transaction ID, and not whether a reply arrived. The caller must show
// separately that the selected request is the only write of that size.
//
// Decoded mode measures complete outgoing frames, even across writes. In
// undecoded mode only whole socket writes can be counted and measured.
//
// The gate observes bytes given to net.Conn.Write and returned by
// net.Conn.Read. It does not count executions by the daemon.
type OSDReplyGate struct {
	mu          sync.Mutex
	decoded     bool
	threshold   int
	marker      []byte
	armed       bool
	bound       bool
	holder      *osdReplyGateConn
	connections int
	state       OSDReplyGateState
	boundOnce   sync.Once
	boundCh     chan struct{}
	heldOnce    sync.Once
	heldCh      chan struct{}
}

// OSDHeldReply identifies the frame a decoded gate withheld.
type OSDHeldReply struct {
	Connection  int    `json:"connection"`
	Type        uint16 `json:"type"`
	Transaction uint64 `json:"transaction"`
	Sequence    uint64 `json:"sequence"`
	FrameBytes  int    `json:"frame_bytes"`
}

// OSDReplyGateState is what the gate observed. Fields a mode cannot observe
// stay nil: a nil count is "not observed", never zero.
type OSDReplyGateState struct {
	Decoded     bool `json:"decoded"`
	Threshold   int  `json:"threshold"`
	Connections int  `json:"connections"`
	// Bound, BoundConnection (1-based dial order) and BoundWriteBytes
	// describe the frame (undecoded mode, the write) the gate bound to.
	Bound           bool `json:"bound"`
	BoundConnection int  `json:"bound_connection,omitempty"`
	BoundWriteBytes int  `json:"bound_write_bytes,omitempty"`
	// LargeWrites counts decoded frames or undecoded writes of at least Threshold bytes on every wrapped
	// connection since the gate was created.
	LargeWrites int `json:"large_writes"`
	// Decoded mode only.
	Transaction       *uint64       `json:"transaction,omitempty"`
	Sequence          *uint64       `json:"sequence,omitempty"`
	MarkedRequests    *int          `json:"marked_requests,omitempty"`
	MarkedConnections []int         `json:"marked_connections,omitempty"`
	Held              *OSDHeldReply `json:"held,omitempty"`
	// Undecoded mode only: bytes arrived on the bound connection after the
	// binding and were withheld. They are not attributable to any message.
	WithheldBytesSeen *bool `json:"withheld_bytes_seen,omitempty"`
	// Error is the first reason a decoded stream could not be followed. The
	// gate then forwards that connection unchanged and withholds nothing.
	Error string `json:"error,omitempty"`
}

// NewOSDReplyGate returns a gate for CRC streams (decoded) or for streams it
// cannot read. threshold must be positive.
func NewOSDReplyGate(decoded bool, threshold int) *OSDReplyGate {
	g := &OSDReplyGate{decoded: decoded, threshold: threshold, boundCh: make(chan struct{}), heldCh: make(chan struct{})}
	g.state.Decoded, g.state.Threshold = decoded, threshold
	if decoded {
		g.state.MarkedRequests = new(int)
	} else {
		g.state.WithheldBytesSeen = new(bool)
	}
	return g
}

// Wrap gates one freshly dialed connection, before any byte is exchanged.
func (g *OSDReplyGate) Wrap(conn net.Conn) net.Conn {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.connections++
	g.state.Connections = g.connections
	c := &osdReplyGateConn{Conn: conn, gate: g, index: g.connections, closed: make(chan struct{})}
	if g.decoded {
		c.Conn = NewCRCReplyConn(conn, CRCReplyHooks{
			Written:  func(m message.Message, n int) { g.written(c, m, n) },
			Withhold: func(m message.Message, n int) bool { return g.withholds(c, m, n) },
			Held:     c.notifyHeld, Fail: g.fail,
		})
	}
	return c
}

// Arm selects the request whose reply is withheld. A decoded gate needs the
// marker; an undecoded gate ignores it. Only the first matching write binds.
func (g *OSDReplyGate) Arm(marker []byte) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.threshold <= 0 || g.decoded && len(marker) < 16 {
		return errors.New("OSD reply gate needs a positive threshold and, when decoding, a marker of at least 16 bytes")
	}
	if g.armed {
		return errors.New("OSD reply gate is already armed")
	}
	g.marker, g.armed = bytes.Clone(marker), true
	return nil
}

// Bound is closed when the gate binds to a write.
func (g *OSDReplyGate) Bound() <-chan struct{} { return g.boundCh }

// Held is closed when a decoded gate holds the bound reply, or when an
// undecoded gate withholds the first bytes after its binding.
func (g *OSDReplyGate) Held() <-chan struct{} { return g.heldCh }

// State returns a copy of what the gate observed so far.
func (g *OSDReplyGate) State() OSDReplyGateState {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.state
	if s.Transaction != nil {
		s.Transaction, s.Sequence = clone(s.Transaction), clone(s.Sequence)
	}
	s.MarkedRequests, s.Held, s.WithheldBytesSeen = clone(s.MarkedRequests), clone(s.Held), clone(s.WithheldBytesSeen)
	s.MarkedConnections = append([]int(nil), s.MarkedConnections...)
	return s
}

func clone[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// CloseHeld closes only the connection whose received bytes are withheld.
func (g *OSDReplyGate) CloseHeld() error {
	g.mu.Lock()
	holder := g.holder
	g.mu.Unlock()
	if holder == nil {
		return errors.New("the OSD reply gate holds no connection")
	}
	return holder.Close()
}

func (g *OSDReplyGate) fail(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.state.Error == "" {
		g.state.Error = err.Error()
	}
}

// written is called before the last bytes of a frame or an undecoded write leave.
func (g *OSDReplyGate) written(c *osdReplyGateConn, m message.Message, size int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	large := g.threshold > 0 && size >= g.threshold
	if large {
		g.state.LargeWrites++
	}
	if !g.decoded {
		if large && g.armed && !g.bound {
			g.bind(c, size)
			c.blockAll = true
		}
		return
	}
	if !g.armed || m.Type != ceph.OSDOpMessage || !bytes.Contains(m.Front, g.marker) && !bytes.Contains(m.Middle, g.marker) && !bytes.Contains(m.Data, g.marker) {
		return
	}
	*g.state.MarkedRequests++
	g.state.MarkedConnections = append(g.state.MarkedConnections, c.index)
	if !g.bound {
		transaction, sequence := m.Transaction, m.Sequence
		g.state.Transaction, g.state.Sequence = &transaction, &sequence
		g.bind(c, size)
	}
}

func (g *OSDReplyGate) bind(c *osdReplyGateConn, size int) {
	g.bound, g.holder = true, c
	g.state.Bound, g.state.BoundConnection, g.state.BoundWriteBytes = true, c.index, size
	g.boundOnce.Do(func() { close(g.boundCh) })
}

func (g *OSDReplyGate) withholds(c *osdReplyGateConn, m message.Message, frameBytes int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.bound || g.holder != c || m.Type != ceph.OSDOpReplyMessage || m.Transaction != *g.state.Transaction {
		return false
	}
	g.state.Held = &OSDHeldReply{c.index, m.Type, m.Transaction, m.Sequence, frameBytes}
	return true
}

type osdReplyGateConn struct {
	net.Conn
	gate      *OSDReplyGate
	index     int
	closed    chan struct{}
	closeOnce sync.Once
	closeErr  error
	// blockAll is set under gate.mu before the binding write leaves and read
	// under gate.mu afterwards (undecoded mode).
	blockAll bool

	readMu sync.Mutex
}

func (c *osdReplyGateConn) Write(p []byte) (int, error) {
	if !c.gate.decoded {
		c.gate.written(c, message.Message{}, len(p))
	}
	return c.Conn.Write(p)
}
func (c *osdReplyGateConn) notifyHeld() { c.gate.heldOnce.Do(func() { close(c.gate.heldCh) }) }

func (c *osdReplyGateConn) Read(p []byte) (int, error) {
	if c.gate.decoded {
		return c.Conn.Read(p)
	}
	if len(p) == 0 {
		return 0, nil
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	n, err := c.Conn.Read(p)
	c.gate.mu.Lock()
	block := n > 0 && c.blockAll
	if block {
		*c.gate.state.WithheldBytesSeen = true
	}
	c.gate.mu.Unlock()
	if block {
		c.notifyHeld()
		<-c.closed
		return 0, net.ErrClosed
	}
	return n, err
}

// Close closes the underlying connection once and gives every caller that
// result: the session also closes its connection once its parked read is
// released, and that second Close must not turn the first into an error.
func (c *osdReplyGateConn) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.Conn.Close()
		close(c.closed)
	})
	return c.closeErr
}
