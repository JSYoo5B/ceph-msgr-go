package daemontest

import (
	"bytes"
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// StopStep selects an intentional early stop in the dialing script.
type StopStep string

const (
	AfterConnect StopStep = "connect"
	BeforeHello  StopStep = "hello"
)

// OSDPeer is a test peer that connected as an OSD or client to a Go
// acceptor, built from this repository's frame and CephX code: its
// sessions are synthetic, not interoperability evidence.
type OSDPeer struct {
	Conn   net.Conn
	R      *transport.Reader
	W      *transport.Writer
	Server transport.Frame
	Gid    uint64
}

// OSDPeerConfig selects what DialOSDPeer presents.
type OSDPeerConfig struct {
	Mode     messenger.ConnectionMode
	Osd      uint64
	GlobalID uint64
	SecretID uint64
	RingKey  cephx.Key
	Target   ceph.Address
	// StopAfter ends the handshake early: "hello" stops before HELLO.
	StopAfter StopStep
	// client makes the peer client.test (entity type CLIENT) whose
	// CLIENT_IDENT numeric name is its global ID; IdentWrongID sends another.
	Client, IdentWrongID bool
	// PeerType, when set, makes the peer that entity type (ticket entity
	// "x") whose CLIENT_IDENT numeric name is its global ID; service is the
	// authorizer's service (zero: MGR); supported and required, when set,
	// replace the CLIENT_IDENT masks.
	PeerType            uint8
	Service             uint32
	Supported, Required uint64
}

// OSDTicketInfo is the sealed ticket blob of osd.<osd>.
func OSDTicketInfo(t *testing.T, ringKey cephx.Key, sessionBytes []byte, osd, globalID uint64) []byte {
	return PeerTicketInfo(t, ringKey, sessionBytes, ceph.EntityTypeOSD, fmt.Sprint(osd), globalID)
}

// PeerTicketInfo is a CephX ticket blob for the named entity sealed with
// ringKey.
func PeerTicketInfo(t *testing.T, ringKey cephx.Key, sessionBytes []byte, entityType uint32, entityID string, globalID uint64) []byte {
	t.Helper()
	return peertest.Ticket(t, ringKey, sessionBytes, entityType, entityID, globalID, 0, uint32(time.Now().Add(time.Hour).Unix()))
}

// DialOSDPeer runs an OSD-shaped initiating handshake against address.
func DialOSDPeer(t *testing.T, address string, c OSDPeerConfig) (*OSDPeer, error) {
	t.Helper()
	raw, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		return nil, err
	}
	_ = raw.SetDeadline(time.Now().Add(5 * time.Second))
	if c.StopAfter == AfterConnect {
		return &OSDPeer{Conn: raw}, nil
	}
	fail := func(err error) (*OSDPeer, error) { _ = raw.Close(); return nil, err }
	local := transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}
	script, err := peertest.Begin(raw, local, 1<<20, true)
	if err != nil {
		return fail(err)
	}
	r, w, write := script.R, script.W, script.Write
	if c.StopAfter == BeforeHello {
		return &OSDPeer{Conn: raw, R: r, W: w}, nil
	}
	if c.StopAfter != "" {
		return fail(fmt.Errorf("unknown stop step %q", c.StopAfter))
	}
	hello := wire.Encoder{}
	if c.PeerType != 0 {
		hello.U8(c.PeerType)
	} else if c.Client {
		hello.U8(uint8(ceph.EntityTypeClient))
	} else {
		hello.U8(4)
	}
	c.Target.Encode(&hello)
	if err := write(transport.Hello, hello.Data); err != nil {
		return fail(err)
	}
	if f, err := r.Read(); err != nil || f.Tag != transport.Hello {
		return fail(fmt.Errorf("hello: %v", err))
	}
	session, sessionBytes := clienttest.CredentialKey(t)
	blob := OSDTicketInfo(t, c.RingKey, sessionBytes, c.Osd, c.GlobalID)
	if c.Client {
		blob = PeerTicketInfo(t, c.RingKey, sessionBytes, ceph.EntityTypeClient, "test", c.GlobalID)
	}
	if c.PeerType != 0 {
		blob = PeerTicketInfo(t, c.RingKey, sessionBytes, uint32(c.PeerType), "x", c.GlobalID)
	}
	service := c.Service
	if service == 0 {
		service = ceph.EntityTypeMgr
	}
	authorizer := peertest.Proof{Key: cephx.FromKey(session), GlobalID: c.GlobalID, Service: service, SecretID: c.SecretID, Ticket: blob}
	payload, err := authorizer.Payload(nil)
	if err != nil {
		return fail(err)
	}
	request := wire.Encoder{}
	request.U32(2)
	request.U32(1)
	request.U32(uint32(connect.Mode(c.Mode)))
	request.Bytes(payload)
	if err := write(transport.AuthRequest, request.Data); err != nil {
		return fail(err)
	}
	var secret []byte
	gid := uint64(0)
	for done := false; !done; {
		f, err := r.Read()
		if err != nil {
			return fail(err)
		}
		if len(f.Segments) != 1 {
			return fail(message.ErrFrame)
		}
		d := wire.NewDecoder(f.Segments[0])
		switch f.Tag {
		case transport.AuthReplyMore:
			proof, err := authorizer.Payload(d.Bytes())
			if err != nil {
				return fail(err)
			}
			more := wire.Encoder{}
			more.Bytes(proof)
			if err := write(transport.AuthRequestMore, more.Data); err != nil {
				return fail(err)
			}
		case transport.AuthDone:
			gid = d.U64()
			if d.U32() != uint32(connect.Mode(c.Mode)) {
				return fail(message.ErrFrame)
			}
			if secret, err = authorizer.Finish(d.Bytes(), connect.Mode(c.Mode) == messenger.SecureMode); err != nil {
				return fail(err)
			}
			done = true
		case transport.AuthBadMethod:
			return fail(&ceph.AuthenticationError{Method: d.U32(), Code: int32(d.U32())})
		default:
			return fail(fmt.Errorf("tag %d", f.Tag))
		}
	}
	if err := script.Authenticate(func() (cephx.Key, []byte, error) {
		if connect.Mode(c.Mode) == messenger.SecureMode {
			return authorizer.Key, secret, nil
		}
		return authorizer.Key, nil, nil
	}, nil); err != nil {
		return fail(err)
	}
	ident := wire.Encoder{}
	ceph.EncodeAddresses(&ident, []ceph.Address{{Type: 2, Nonce: 9, Endpoint: netip.MustParseAddrPort("192.0.2.30:6802")}})
	c.Target.Encode(&ident)
	switch {
	case c.PeerType != 0:
		ident.U64(c.GlobalID)
	case c.Client && c.IdentWrongID:
		ident.U64(c.GlobalID + 1)
	case c.Client:
		ident.U64(c.GlobalID)
	default:
		ident.U64(c.Osd)
	}
	ident.U64(1)
	if c.Supported != 0 {
		ident.U64(c.Supported)
	} else {
		ident.U64(^uint64(0) >> 2)
	}
	if c.Required != 0 {
		ident.U64(c.Required)
	} else {
		ident.U64(1<<0 | 1<<9 | 1<<13 | 1<<59)
	}
	ident.U64(1)
	ident.U64(0)
	if err := write(transport.ClientIdent, ident.Data); err != nil {
		return fail(err)
	}
	server, err := r.Read()
	if err != nil {
		return fail(err)
	}
	if server.Tag != transport.ServerIdent {
		return fail(fmt.Errorf("server ident tag %d", server.Tag))
	}
	_ = raw.SetDeadline(time.Time{})
	return &OSDPeer{Conn: raw, R: r, W: w, Server: server, Gid: gid}, nil
}

// Send writes one message frame of type typ with front.
func (o *OSDPeer) Send(t *testing.T, seq uint64, typ uint16, front []byte) {
	t.Helper()
	if err := o.W.Write(transport.MessageFrame(message.Message{Sequence: seq, Type: typ, Version: 1, CompatVersion: 1, Front: front})); err != nil {
		t.Fatal(err)
	}
}

// AcceptKey is a fixed rotating key filled with fill.
func AcceptKey(fill byte) cephx.Key {
	e := wire.Encoder{}
	e.U16(2)
	e.U32(0)
	e.U32(0)
	e.U16(32)
	e.Raw(bytes.Repeat([]byte{fill}, 32))
	return cephx.DecodeKey(wire.NewDecoder(e.Data))
}

// Message writes m as one message frame.
func (o *OSDPeer) Message(t *testing.T, m message.Message) {
	t.Helper()
	if err := o.W.Write(transport.MessageFrame(m)); err != nil {
		t.Fatal(err)
	}
}

// Next returns the next message frame the MGR sent, skipping ACKs and
// keepalives.
func (o *OSDPeer) Next(t *testing.T) message.Message {
	t.Helper()
	_ = o.Conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		f, err := o.R.Read()
		if err != nil {
			t.Fatal("MGR frame", err)
		}
		if f.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(f)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
}
