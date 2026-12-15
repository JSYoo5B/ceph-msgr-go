// Package daemontest holds the test doubles the daemon roles' tests share
// (packages daemon/mgr, daemon/osd and daemon/mds): a synthetic MON, an
// OSD-shaped test peer and small network and context helpers. It is
// imported only from _test.go files; package daemon/presence's own tests
// cannot import it.
package daemontest

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// FakeMon is a synthetic MON for the MGR daemon role. It shares the Go
// frame codec and CephX implementation, so it checks state transitions and
// message routing, not wire compatibility; the native vectors in
// internal/proto/mgr and the native integration test cover those.
type FakeMon struct {
	T     *testing.T
	Fsid  [16]byte
	Mu    sync.Mutex
	Gids  []uint64 // GID per connection; the last repeats
	Conns []*FakeMonConn
	Ready chan *FakeMonConn
	// Rings returns the rotating set for the n-th rotating request (from 0).
	Rings      func(n int) []cephx.RotatingKey
	Rotations  int
	Renewals   int
	Beacons    []cephmaps.MgrBeacon
	Hello      []uint8
	Reclaims   []uint64
	AuthTTL    time.Duration
	AuthEpoch  uint32
	OnRotating func(conn *FakeMonConn, n int) bool // false withholds the reply
	// MonMap overrides the minimum release and FSID of the MonMap sent on
	// the index-th connection (from 0); nil sends release 20 and fsid.
	MonMap func(index int) (release uint8, fsid [16]byte)
	// reports are the MMonMgrReports received; wrap, when set, wraps the
	// MON side of each connection.
	Reports []message.Message
	Wrap    func(net.Conn) net.Conn
	// The OSD and MDS roles' tests set entity, name and services (default
	// MGR, "x", MgrDaemonServices) and ExtraTickets (default
	// mockServiceTickets); ServerFeatures, when nonzero, replaces the
	// SERVER_IDENT features. Idents are the CLIENT_IDENTs received,
	// received the messages of no case below.
	Entity         uint32
	Name           string
	Services       uint32
	ExtraTickets   func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error)
	ServerFeatures uint64
	Idents         []ClientIdent
	Received       []message.Message
}

// ClientIdent is one CLIENT_IDENT a fake peer received.
type ClientIdent struct {
	Addresses           []ceph.Address
	Name                uint64
	Supported, Required uint64
}

// FakeMonConn is one MON session FakeMon served; Push sends on it.
type FakeMonConn struct {
	Conn net.Conn
	Send func(message.Message) error
	Mu   sync.Mutex
}

// Push sends m on the session.
func (c *FakeMonConn) Push(m message.Message) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()
	return c.Send(m)
}

// NewFakeMon returns a FakeMon of one fixed FSID and global ID 4242 that
// issues a fresh rotating set for each rotating request.
func NewFakeMon(t *testing.T) *FakeMon {
	return &FakeMon{T: t, Fsid: [16]byte{1}, Gids: []uint64{4242}, Ready: make(chan *FakeMonConn, 16), Rings: func(n int) []cephx.RotatingKey {
		key, _ := clienttest.CredentialKey()
		base := time.Now().Add(time.Hour)
		var keys []cephx.RotatingKey
		for i := range 3 {
			keys = append(keys, cephx.RotatingKey{ID: uint64(5 + 3*n + i), Key: cephx.FromKey(key), Expires: base.Add(time.Duration(i) * time.Hour)})
		}
		return keys
	}}
}

// Options returns daemon options whose MON is f: identity mgr.x with the
// test credential, short timeouts and every dial served by f.
func (f *FakeMon) Options() daemoncore.Options {
	key, _ := clienttest.CredentialKey()
	return daemoncore.Options{Monitors: []string{"192.0.2.1:3300"}, Identity: "mgr.x", Key: key, ConnectTimeout: time.Second, KeepaliveInterval: 100 * time.Millisecond, KeepaliveTimeout: 30 * time.Second, DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		client, peer := net.Pipe()
		go f.Serve(peer)
		return client, nil
	}}
}

// EncodeRotatingReply is an MAuthReply carrying keys sealed for principal.
func EncodeRotatingReply(t *testing.T, principal cephx.Key, keys []cephx.RotatingKey, gid uint64) message.Message {
	t.Helper()
	plain := wire.Encoder{}
	plain.U8(1)
	plain.U32(uint32(len(keys)))
	_, encoded := clienttest.CredentialKey()
	var max uint64
	for _, key := range keys {
		plain.U64(key.ID)
		plain.U8(1)
		plain.Raw(encoded) // the mock credential's CryptoKey encoding
		plain.U32(uint32(key.Expires.Unix()))
		plain.U32(uint32(key.Expires.Nanosecond()))
		max = key.ID
	}
	plain.U64(max)
	ciphertext, err := principal.Seal(0x20, plain.Data)
	if err != nil {
		t.Fatal(err)
	}
	result := wire.Encoder{}
	result.U16(0x0400)
	result.U32(0)
	result.Bytes(ciphertext)
	return AuthReplyMessage(gid, 0, result.Data)
}

// AuthReplyMessage is an MAuthReply of CephX with result as its payload.
func AuthReplyMessage(gid uint64, code int32, result []byte) message.Message {
	e := wire.Encoder{}
	e.U32(2)
	e.U32(uint32(code))
	e.U64(gid)
	e.Bytes(result)
	e.String("")
	return message.Message{Type: ceph.AuthReplyMessage, Version: 1, CompatVersion: 1, Front: e.Data}
}

// Serve runs one MON session on conn until it ends.
func (f *FakeMon) Serve(conn net.Conn) {
	defer cleanuptest.Close(conn)
	f.Mu.Lock()
	if f.Wrap != nil {
		conn = f.Wrap(conn)
	}
	index := len(f.Conns)
	gid := f.Gids[min(index, len(f.Gids)-1)]
	authTTL, authEpoch := f.AuthTTL, f.AuthEpoch
	release, fsid := uint8(20), f.Fsid
	if f.MonMap != nil {
		release, fsid = f.MonMap(index)
	}
	entity, name, services := f.Entity, f.Name, f.Services
	if entity == 0 {
		entity, name, services = 0x10, "x", cephx.MgrDaemonServices
	}
	serverFeatures := f.ServerFeatures
	f.Mu.Unlock()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	var ident ClientIdent
	extra := f.ExtraTickets
	if extra == nil {
		extra = func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error) {
			return clienttest.ServiceTickets(key, encoded, services, ttl)
		}
	}
	cfg := clienttest.Peer{FSID: f.Fsid, Release: 20, Role: 1, ClientID: gid, Entity: entity, Name: name, Services: services, AuthTTL: authTTL, MgrTTL: authTTL, ServerFeatures: serverFeatures,
		ClientAddresses: func(a []ceph.Address) { ident.Addresses = a },
		ClientName:      func(n, s, r uint64) { ident.Name, ident.Supported, ident.Required = n, s, r },
		ExtraTickets:    extra,
		HelloEntity:     func(e uint8) { f.Mu.Lock(); f.Hello = append(f.Hello, e); f.Mu.Unlock() },
		AuthProof: func(previous, _ uint64, _ []byte) {
			f.Mu.Lock()
			f.Reclaims = append(f.Reclaims, previous)
			f.Mu.Unlock()
		}}
	r, w, err := clienttest.Authenticate(conn, cfg)
	if err != nil {
		return
	}
	var sequence uint64
	c := &FakeMonConn{Conn: conn}
	c.Send = func(m message.Message) error {
		sequence++
		m.Sequence = sequence
		if m.Version == 0 {
			m.Version = 1
		}
		return w.Write(transport.MessageFrame(m))
	}
	f.Mu.Lock()
	f.Conns = append(f.Conns, c)
	f.Idents = append(f.Idents, ident)
	f.Mu.Unlock()
	if c.Push(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMapAuthEpoch(release, fsid, []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}}, 1, authEpoch)}) != nil {
		return
	}
	f.Ready <- c
	key, encoded := clienttest.CredentialKey()
	for {
		frame, err := r.Read()
		if err != nil {
			return
		}
		if frame.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(frame)
		if err != nil {
			return
		}
		switch m.Type {
		case ceph.MgrBeaconMessage:
			beacon, err := DecodeMgrBeacon(m)
			if err != nil {
				f.T.Error("beacon decode", err)
				return
			}
			f.Mu.Lock()
			f.Beacons = append(f.Beacons, beacon)
			f.Mu.Unlock()
		case ceph.MonMgrReportMessage:
			f.Mu.Lock()
			f.Reports = append(f.Reports, m)
			f.Mu.Unlock()
		case ceph.AuthMessage:
			d := wire.NewDecoder(m.Front)
			d.Raw(18)
			if d.U32() != 2 {
				f.T.Error("MAuth protocol")
				return
			}
			payload := d.Bytes()
			d.U32()
			if d.Done() != nil || len(payload) < 2 {
				f.T.Error("MAuth shape")
				return
			}
			if payload[0] == 0x00 && payload[1] == 0x04 {
				f.Mu.Lock()
				n := f.Rotations
				f.Rotations++
				keys, hook := f.Rings(n), f.OnRotating
				f.Mu.Unlock()
				if hook != nil && !hook(c, n) {
					continue
				}
				if c.Push(EncodeRotatingReply(f.T, cephx.FromKey(key), keys, gid)) != nil {
					return
				}
				continue
			}
			f.Mu.Lock()
			f.Renewals++
			ttl := f.AuthTTL
			f.Mu.Unlock()
			tickets, err := clienttest.Ticket(cephx.FromKey(key), encoded, ceph.EntityTypeAuth, ttl)
			if err != nil {
				return
			}
			extra, err := extra(cephx.FromKey(key), encoded, ttl)
			if err != nil {
				return
			}
			result := wire.Encoder{}
			result.U16(0x100)
			result.U32(0)
			result.Raw(tickets)
			result.Bytes(nil)
			result.Bytes(extra)
			if c.Push(AuthReplyMessage(gid, 0, result.Data)) != nil {
				return
			}
		default:
			f.Mu.Lock()
			f.Received = append(f.Received, m)
			f.Mu.Unlock()
		}
	}
}

// Next returns the next session Serve admitted, failing t after 5 s.
func (f *FakeMon) Next(t *testing.T) *FakeMonConn {
	t.Helper()
	select {
	case c := <-f.Ready:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("no MON session")
		return nil
	}
}

// DecodeMgrBeacon reads an MMgrBeacon v11 front for the tests; the
// product only encodes beacons.
func DecodeMgrBeacon(m message.Message) (cephmaps.MgrBeacon, error) {
	var b cephmaps.MgrBeacon
	if m.Type != ceph.MgrBeaconMessage || m.Version != 11 || m.CompatVersion != 8 || m.Priority != 196 {
		return b, message.ErrFrame
	}
	d := wire.NewDecoder(m.Front)
	d.Raw(18)
	b.ServerAddresses = ceph.DecodeAddresses(d)
	b.GlobalID = d.U64()
	b.Available = d.Bool()
	b.Name = d.String()
	copy(b.FSID[:], d.Raw(16))
	n := d.Count(4, 1024)
	for range n {
		_ = d.String()
	}
	n = d.Count(6, 1024)
	for range n {
		_, c := d.Struct(1)
		command := cephmaps.MgrCommand{Command: c.String(), Help: c.String(), Module: c.String(), Permissions: c.String()}
		_ = c.String()
		command.Flags = c.U64()
		d.Fail(c.Done())
		b.Commands = append(b.Commands, command)
	}
	for _, target := range []*map[string]string{&b.Metadata, &b.Services} {
		n = d.Count(8, 1024)
		*target = make(map[string]string, n)
		for range n {
			k := d.String()
			(*target)[k] = d.String()
		}
	}
	n = d.Count(6, 1024)
	for range n {
		_, info := d.Struct(2)
		b.Modules = append(b.Modules, cephmaps.ModuleInfo{Name: info.String(), CanRun: info.Bool(), ErrorString: info.String()})
	}
	b.Features = d.U64()
	n = d.Count(5, 1024)
	for range n {
		b.Clients = append(b.Clients, cephmaps.MgrClient{Addresses: ceph.DecodeAddresses(d)})
	}
	if names := d.Count(4, 1024); names != n {
		return b, message.ErrFrame
	}
	for i := range n {
		b.Clients[i].Name = d.String()
	}
	return b, d.Done()
}

// MgrMap is an MMgrMap of epoch with active as its active daemon and
// standbys as its standbys.
func MgrMap(epoch uint32, active uint64, available bool, addresses []ceph.Address, standbys ...uint64) message.Message {
	e := wire.Encoder{}
	e.U32(epoch)
	ceph.EncodeAddresses(&e, addresses)
	e.U64(active)
	if available {
		e.U8(1)
	} else {
		e.U8(0)
	}
	e.String("a")
	e.U32(uint32(len(standbys)))
	for _, gid := range standbys {
		e.U64(gid)
		info := wire.Encoder{}
		info.U64(gid)
		info.String("x")
		info.U32(0)
		info.U32(0)
		info.U64(0)
		e.Struct(4, 1, info.Data)
	}
	e.U32(0)
	e.U32(0)
	e.U32(0)
	clienttest.MgrMapTail(&e)
	out := wire.Encoder{}
	out.Struct(14, 6, e.Data)
	return message.Message{Type: ceph.MgrMapMessage, Front: out.Data}
}

// ReceivedReports returns the MMonMgrReports received so far.
func (f *FakeMon) ReceivedReports() []message.Message {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return append([]message.Message(nil), f.Reports...)
}

// FakeMonEndpoint is the MON address the role tests dial FakeMon at.
const FakeMonEndpoint = "192.0.2.1:3300"
