package integration_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"io"
	"net"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// mapVersionRelay is a test-only CRC observer. It forwards the original bytes,
// including authentication transcripts, and discards exactly one matching
// MMonGetVersionReply. It keeps reading the peer after that discard: transport
// EOF must remain observable without a local Close or a keepalive timeout.
// Secure or compressed frames are deliberately outside this relay's contract.
type mapVersionRelay struct {
	mu       sync.Mutex
	nextConn uint64
	dialed   []string
	armed    bool
	target   *mapVersionRequest
	requests []mapVersionRequest
	replies  []mapVersionReply
	tells    []mapVersionTell
	held     chan mapVersionReply
	sent     chan mapVersionRequest
	ended    chan mapVersionRelayEnd
}

// mapVersionTell is one daemon-local command observed on a relayed
// connection. Answered is set by the MCommandReply with the same connection
// and TID. A tell answered on the target's connection with a later Messenger
// sequence shows that the peer read past the target request.
type mapVersionTell struct {
	Connection, TID, Sequence uint64
	Answered                  bool
}

type mapVersionRequest struct {
	Connection, TID, Sequence, Handle uint64
	Endpoint, Kind                    string
}

type mapVersionReply struct {
	Request mapVersionRequest
	Newest  uint64
	Oldest  uint64
	Held    bool
}

type mapVersionRelayEnd struct {
	Connection uint64
	Err        error
	At         time.Time
}

func newMapVersionRelay() *mapVersionRelay {
	return &mapVersionRelay{held: make(chan mapVersionReply, 1), sent: make(chan mapVersionRequest, 1), ended: make(chan mapVersionRelayEnd, 16)}
}

func (r *mapVersionRelay) wrap(conn net.Conn, endpoint string) net.Conn {
	r.mu.Lock()
	r.nextConn++
	id := r.nextConn
	if len(r.dialed) < 64 {
		r.dialed = append(r.dialed, endpoint)
	}
	r.mu.Unlock()
	c := &mapVersionRelayConn{Conn: conn, relay: r, id: id, endpoint: endpoint}
	c.reader = transport.NewReader(io.TeeReader(conn, &c.raw), mapVersionRelayLimit)
	return c
}

func (r *mapVersionRelay) arm() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.armed = true
}

// connections returns how many connections the relay has wrapped.
func (r *mapVersionRelay) connections() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nextConn
}

// endpoints returns the dialed endpoint of each wrapped connection, in order.
func (r *mapVersionRelay) endpoints() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.dialed...)
}

// tellExchanges returns the daemon-local command receipts in wire order.
func (r *mapVersionRelay) tellExchanges() []mapVersionTell {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]mapVersionTell(nil), r.tells...)
}

func (r *mapVersionRelay) snapshot() ([]mapVersionRequest, []mapVersionReply) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]mapVersionRequest(nil), r.requests...), append([]mapVersionReply(nil), r.replies...)
}

// requestLocked runs only after every byte of this frame was written to the
// underlying connection. Peer receipt is established separately by the reply.
func (r *mapVersionRelay) requestLocked(c *mapVersionRelayConn, m message.Message) error {
	if m.Type == ceph.TellCommandMessage {
		if len(r.tells) >= 1024 {
			return errors.New("map-version relay tell receipt bound")
		}
		r.tells = append(r.tells, mapVersionTell{Connection: c.id, TID: m.Transaction, Sequence: m.Sequence})
		return nil
	}
	if m.Type != ceph.MonGetVersionMessage {
		return nil
	}
	d := wire.NewDecoderLimit(m.Front, mapVersionRelayLimit)
	handle, kind := d.U64(), d.String()
	if err := d.Done(); err != nil {
		return err
	}
	if len(r.requests) >= 16 || handle == 0 || m.Transaction == 0 {
		return errors.New("map-version relay request identity or receipt bound")
	}
	request := mapVersionRequest{c.id, m.Transaction, m.Sequence, handle, c.endpoint, kind}
	r.requests = append(r.requests, request)
	if r.armed && r.target == nil && kind == "osdmap" {
		r.target = &request
		r.sent <- request
	}
	return nil
}

func (r *mapVersionRelay) reply(c *mapVersionRelayConn, m message.Message) (bool, error) {
	if m.Type == ceph.TellCommandReplyMessage {
		r.mu.Lock()
		defer r.mu.Unlock()
		for i := range r.tells {
			if r.tells[i].Connection == c.id && r.tells[i].TID == m.Transaction {
				r.tells[i].Answered = true
			}
		}
		return false, nil
	}
	if m.Type != ceph.MonGetVersionReplyMessage {
		return false, nil
	}
	decoded, err := mon.DecodeMonGetVersionReply(m, mapVersionRelayLimit)
	if err != nil {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, request := range r.requests {
		if request.Connection != c.id || request.TID != m.Transaction || request.Handle != decoded.Handle {
			continue
		}
		if len(r.replies) >= 16 {
			return false, errors.New("map-version relay reply receipt bound")
		}
		reply := mapVersionReply{Request: request, Newest: decoded.Newest, Oldest: decoded.Oldest}
		if r.target != nil && *r.target == request {
			reply.Held = true
			r.target = nil
			r.armed = false
			r.held <- reply
		}
		r.replies = append(r.replies, reply)
		return reply.Held, nil
	}
	// Do not hide or discard a reply that cannot be joined to a transmitted
	// request. It remains available to the product's correlation checks.
	return false, nil
}

const mapVersionRelayLimit = 1 << 20

type mapVersionRelayConn struct {
	net.Conn
	relay        *mapVersionRelay
	id           uint64
	endpoint     string
	readMu       sync.Mutex
	writeMu      sync.Mutex
	readBanner   bool
	writeBanner  bool
	reader       *transport.Reader
	raw          bytes.Buffer
	readPending  []byte
	writePending []byte
	endOnce      sync.Once
}

func (c *mapVersionRelayConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if len(p) == 0 {
		return 0, nil
	}
	for len(c.readPending) == 0 {
		c.raw.Reset()
		if !c.readBanner {
			var banner [26]byte
			if _, err := io.ReadFull(io.TeeReader(c.Conn, &c.raw), banner[:]); err != nil {
				return 0, c.ended(err)
			}
			if _, err := transport.ReadBanner(bytes.NewReader(banner[:]), transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}); err != nil {
				return 0, err
			}
			c.readBanner = true
		} else {
			frame, err := c.reader.Read()
			if err != nil {
				return 0, c.ended(err)
			}
			if frame.Tag == transport.Message {
				message, err := transport.DecodeMessage(frame)
				if err != nil {
					return 0, err
				}
				discard, err := c.relay.reply(c, message)
				if err != nil {
					return 0, err
				}
				if discard {
					continue
				}
			}
		}
		c.readPending = bytes.Clone(c.raw.Bytes())
	}
	n := copy(p, c.readPending)
	c.readPending = c.readPending[n:]
	return n, nil
}

func (c *mapVersionRelayConn) ended(err error) error {
	c.endOnce.Do(func() {
		select {
		case c.relay.ended <- mapVersionRelayEnd{c.id, err, time.Now()}:
		default:
		}
	})
	return err
}

func (c *mapVersionRelayConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	// A complete peer reply may arrive before the sending goroutine is
	// scheduled again. Publish completed writes before matching that reply.
	c.relay.mu.Lock()
	defer c.relay.mu.Unlock()
	n, err := c.Conn.Write(p)
	if n > 0 {
		if observeErr := c.observeWritten(p[:n]); observeErr != nil && err == nil {
			err = observeErr
		}
	}
	return n, err
}

func (c *mapVersionRelayConn) observeWritten(p []byte) error {
	if len(c.writePending)+len(p) > mapVersionRelayLimit+128 {
		return errors.New("map-version relay write buffer bound")
	}
	c.writePending = append(c.writePending, p...)
	if !c.writeBanner {
		if len(c.writePending) < 26 {
			return nil
		}
		if _, err := transport.ReadBanner(bytes.NewReader(c.writePending[:26]), transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}); err != nil {
			return err
		}
		c.writePending = c.writePending[26:]
		c.writeBanner = true
	}
	for len(c.writePending) >= 32 {
		preamble := c.writePending[:32]
		n := int(preamble[1])
		if n < 1 || n > 4 || preamble[26] != 0 {
			return errors.New("map-version relay requires uncompressed CRC frames")
		}
		var size uint64 = 32
		for i := 0; i < n; i++ {
			size += uint64(binary.LittleEndian.Uint32(preamble[2+i*6:]))
		}
		if binary.LittleEndian.Uint32(preamble[2:]) != 0 {
			size += 4
		}
		if n > 1 {
			size += 13
		}
		if size > mapVersionRelayLimit+128 {
			return errors.New("map-version relay frame bound")
		}
		if size > uint64(len(c.writePending)) {
			return nil
		}
		frame, err := transport.NewReader(bytes.NewReader(c.writePending[:size]), mapVersionRelayLimit).Read()
		if err != nil {
			return fmt.Errorf("map-version relay outgoing CRC frame: %w", err)
		}
		if frame.Tag == transport.Message {
			message, err := transport.DecodeMessage(frame)
			if err != nil {
				return err
			}
			if err := c.relay.requestLocked(c, message); err != nil {
				return err
			}
		}
		c.writePending = c.writePending[size:]
	}
	return nil
}
