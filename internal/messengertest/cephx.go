package messengertest

import (
	"bytes"
	"encoding/base64"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// EncodedKey is the encoded CephX key of kind (cephx.AES or
// cephx.AES256K) whose secret bytes are all fill.
func EncodedKey(kind uint16, fill byte) []byte {
	n := 16
	if kind == cephx.AES256K {
		n = 32
	}
	e := wire.Encoder{}
	e.U16(kind)
	e.U32(0)
	e.U32(0)
	e.U16(uint16(n))
	e.Raw(bytes.Repeat([]byte{fill}, n))
	return e.Data
}

// Key is the parsed EncodedKey.
func Key(kind uint16, fill byte) cephx.Key {
	key, err := cephx.ParseKey(base64.StdEncoding.EncodeToString(EncodedKey(kind, fill)))
	if err != nil {
		panic(err)
	}
	return key
}

// TicketBlob seals a source-shaped CephXServiceTicketInfo for the entity,
// with the session key of sessionFill.
func TicketBlob(t testing.TB, service cephx.Key, kind uint16, sessionFill byte, entity uint32, id string, globalID uint64) []byte {
	t.Helper()
	e := wire.Encoder{}
	e.U8(1)
	e.U8(2)
	e.U32(entity)
	e.String(id)
	e.U64(globalID)
	e.U64(^uint64(0))
	e.U32(1700000000)
	e.U32(0)
	e.U32(1700003600)
	e.U32(0)
	e.U8(1)
	e.U8(0)
	caps := wire.Encoder{}
	caps.String("allow profile osd")
	e.Bytes(caps.Data)
	e.U32(0)
	e.Raw(EncodedKey(kind, sessionFill))
	blob, err := service.Seal(0x30, e.Data)
	if err != nil {
		t.Fatal(err)
	}
	return blob
}

// ServiceTicket is the CephX side of an accepting MGR and of the peer that
// connects to it: the MGR rotating secret (Service, under SecretID) and a
// MGR service ticket sealed with it for the peer entity (EntityType, osd.3
// unless set, EntityID, GlobalID) with session key Session.
type ServiceTicket struct {
	T        testing.TB
	Kind     uint16
	Service  cephx.Key
	Session  cephx.Key
	SecretID uint64
	EntityID string
	GlobalID uint64
	// PeerType is the HELLO and ticket entity type of the peer (zero: OSD).
	PeerType uint8
}

// NewServiceTicket is osd.3 (global ID 4242) holding a ticket under secret
// ID 7, with keys of kind.
func NewServiceTicket(t testing.TB, kind uint16) ServiceTicket {
	return ServiceTicket{T: t, Kind: kind, Service: Key(kind, 0x31), Session: Key(kind, 0x52), SecretID: 7, EntityID: "3", GlobalID: 4242}
}

// Lookup is the acceptor's exact-ID rotating secret lookup.
func (s *ServiceTicket) Lookup(id uint64) (cephx.Key, bool) {
	if id == s.SecretID {
		return s.Service, true
	}
	return cephx.Key{}, false
}

// Entity is the peer's entity type.
func (s *ServiceTicket) Entity() uint8 {
	if s.PeerType == 0 {
		return 4
	}
	return s.PeerType
}

// Authorizer is the peer's authorizer for service MGR.
func (s *ServiceTicket) Authorizer() *cephx.Authorizer {
	c, err := cephx.NewClient("client.peer", Key(s.Kind, 0x11), 0)
	if err != nil {
		s.T.Fatal(err)
	}
	c.GlobalID = s.GlobalID
	c.Tickets[ceph.EntityTypeMgr] = cephx.Ticket{Key: s.Session, SecretID: s.SecretID, Blob: TicketBlob(s.T, s.Service, s.Kind, 0x52, uint32(s.Entity()), s.EntityID, s.GlobalID), Expires: time.Now().Add(time.Hour)}
	a, err := c.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		s.T.Fatal(err)
	}
	return a
}

// TCPPair is a connected loopback TCP pair.
func TCPPair(t testing.TB) (client, server net.Conn) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(l)
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := l.Accept()
		accepted <- c
	}()
	client, err = net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server = <-accepted
	if server == nil {
		t.Fatal("no accepted connection")
	}
	return client, server
}
