package daemontest

import (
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
	// Client selects client.test when PeerType is zero. Its CLIENT_IDENT
	// name is GlobalID unless IdentWrongID increments it.
	Client, IdentWrongID bool
	// Lossless clears the lossy flag independently of the CLIENT_IDENT cookie.
	Lossless bool
	Cookie   uint64
	// A nonzero PeerType selects the ticket entity type with ID "x"
	// and uses GlobalID as the CLIENT_IDENT name.
	// Service selects the authorizer service and defaults to MGR.
	// Supported and Required override their CLIENT_IDENT masks when nonzero.
	PeerType            uint8
	Service             uint32
	Supported, Required uint64
}

// PeerTicketInfo seals a CephX ticket for the named entity.
func PeerTicketInfo(ringKey cephx.Key, sessionBytes []byte, entityType uint32, entityID string, globalID uint64) ([]byte, error) {
	return peertest.Ticket(ringKey, sessionBytes, entityType, entityID, globalID, 0, uint32(time.Now().Add(time.Hour).Unix()))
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
	role := c.PeerType
	if role == 0 {
		role = uint8(ceph.EntityTypeOSD)
		if c.Client {
			role = uint8(ceph.EntityTypeClient)
		}
	}
	if err := script.Hello(role, c.Target, nil); err != nil {
		return fail(err)
	}
	session, sessionBytes := clienttest.CredentialKey(t)
	entityType, entityID := uint32(ceph.EntityTypeOSD), fmt.Sprint(c.Osd)
	if c.PeerType != 0 {
		entityType, entityID = uint32(c.PeerType), "x"
	} else if c.Client {
		entityType, entityID = ceph.EntityTypeClient, "test"
	}
	blob, err := PeerTicketInfo(c.RingKey, sessionBytes, entityType, entityID, c.GlobalID)
	if err != nil {
		return fail(err)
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
	ident := peertest.Identity{Addresses: []ceph.Address{{Type: ceph.AddressMsgr2, Nonce: 9, Endpoint: netip.MustParseAddrPort("192.0.2.30:6802")}}, Target: c.Target, Name: c.GlobalID, GlobalSeq: 1, Supported: c.Supported, Required: c.Required, Flags: 1, Cookie: c.Cookie}
	if c.Lossless {
		ident.Flags = 0
	}
	if c.PeerType == 0 {
		if !c.Client {
			ident.Name = c.Osd
		} else if c.IdentWrongID {
			ident.Name++
		}
	}
	if ident.Supported == 0 {
		ident.Supported = ^uint64(0) >> 2
	}
	if ident.Required == 0 {
		ident.Required = 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureOSDEnc | 1<<ceph.FeatureMsgAddr2
	}
	if err := script.WriteIdent(ident, nil); err != nil {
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
	return cephx.DecodeKey(wire.NewDecoder(peertest.EncodedKey(cephx.AES256K, fill)))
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
