package messengertest

import (
	"encoding/base64"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
)

// Key is the parsed EncodedKey.
func Key(t testing.TB, kind uint16, fill byte) cephx.Key {
	key, err := cephx.ParseKey(base64.StdEncoding.EncodeToString(peertest.EncodedKey(kind, fill)))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// TicketBlob seals a source-shaped CephXServiceTicketInfo for the entity,
// with the session key of sessionFill.
func TicketBlob(t testing.TB, service cephx.Key, kind uint16, sessionFill byte, entity uint32, id string, globalID uint64) []byte {
	t.Helper()
	blob, err := peertest.Ticket(service, peertest.EncodedKey(kind, sessionFill), entity, id, globalID, 1700000000, 1700003600)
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
	return ServiceTicket{T: t, Kind: kind, Service: Key(t, kind, 0x31), Session: Key(t, kind, 0x52), SecretID: 7, EntityID: "3", GlobalID: 4242}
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
	c, err := cephx.NewClient("client.peer", Key(s.T, s.Kind, 0x11), 0)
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
