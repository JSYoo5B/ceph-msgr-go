package daemontest

import (
	"context"
	"encoding/base64"
	"errors"
	"net"
	"net/netip"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// FakeMon is a synthetic MON for daemon roles. It sends a MonMap after
// authentication without checking a subscription. Tests that depend on
// subscribed topics must check them separately. It shares the Go
// frame codec and CephX implementation, so it checks state transitions and
// message routing, not wire compatibility; the native vectors in
// internal/proto/mgr and the native integration test cover those.
type FakeMon struct {
	T       *testing.T
	key     ceph.Key
	encoded []byte
	Fsid    [16]byte
	Mu      sync.Mutex
	Gids    []uint64 // GID per connection; the last repeats
	Conns   []*FakeMonConn
	Ready   chan *FakeMonConn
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
	// MonMap overrides the minimum release and FSID for each connection
	// indexed from zero. A nil callback selects release 20 and Fsid.
	MonMap  func(index int) (release uint8, fsid [16]byte)
	Reports []message.Message       // MMonMgrReport messages
	Wrap    func(net.Conn) net.Conn // optional MON-side connection wrapper
	// A zero Entity selects MGR, "x" and cephx.MgrDaemonServices.
	Entity   uint32
	Name     string
	Services uint32
	// ExtraTickets overrides initial and renewed service tickets.
	ExtraTickets   func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error)
	ServerFeatures uint64            // nonzero overrides SERVER_IDENT
	Idents         []ClientIdent     // authenticated CLIENT_IDENTs
	Received       []message.Message // all except MMgrBeacon, MMonMgrReport and MAuth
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
	key, encoded := clienttest.CredentialKey(t)
	return &FakeMon{T: t, key: key, encoded: encoded, Fsid: [16]byte{1}, Gids: []uint64{4242}, Ready: make(chan *FakeMonConn, 16), Rings: func(n int) []cephx.RotatingKey {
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
	key := f.key
	return daemoncore.Options{Monitors: []string{"192.0.2.1:3300"}, Identity: "mgr.x", Key: key, ConnectTimeout: time.Second, KeepaliveInterval: 100 * time.Millisecond, KeepaliveTimeout: 30 * time.Second, DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		client, peer := net.Pipe()
		f.Serve(peer)
		return client, nil
	}}
}

// EncodeRotatingReply is an MAuthReply carrying keys sealed for principal.
func EncodeRotatingReply(principal cephx.Key, keys []cephx.RotatingKey, gid uint64) (message.Message, error) {
	plain := wire.Encoder{}
	plain.U8(1)
	plain.U32(uint32(len(keys)))
	var max uint64
	for _, key := range keys {
		plain.U64(key.ID)
		plain.U8(1)
		value, err := key.Key.KeyringValue()
		if err != nil {
			return message.Message{}, err
		}
		encoded, err := base64.StdEncoding.DecodeString(value)
		if err != nil {
			return message.Message{}, err
		}
		plain.Raw(encoded)
		plain.U32(uint32(key.Expires.Unix()))
		plain.U32(uint32(key.Expires.Nanosecond()))
		max = key.ID
	}
	plain.U64(max)
	ciphertext, err := principal.Seal(0x20, plain.Data)
	if err != nil {
		return message.Message{}, err
	}
	result := wire.Encoder{}
	result.U16(0x0400)
	result.U32(0)
	result.Bytes(ciphertext)
	return AuthReplyMessage(gid, 0, result.Data), nil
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

// Serve starts a MON session and joins it at test cleanup.
func (f *FakeMon) Serve(conn net.Conn) {
	peertest.Run(f.T, conn, func() error { return f.serve(conn) })
}

func (f *FakeMon) serve(conn net.Conn) error {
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
		entity, name, services = ceph.EntityTypeMgr, "x", cephx.MgrDaemonServices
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
	cfg := clienttest.Peer{Role: 1, ClientID: gid, Entity: entity, Name: name, Services: services, AuthTTL: authTTL, MgrTTL: authTTL, ServerFeatures: serverFeatures,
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
		return err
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
	if err := c.Push(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMapAuthEpoch(release, fsid, []ceph.Address{{Type: ceph.AddressMsgr2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}}, 1, authEpoch)}); err != nil {
		return err
	}
	f.Ready <- c
	key, encoded := f.key, f.encoded
	for {
		frame, err := r.Read()
		if err != nil {
			return err
		}
		if frame.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(frame)
		if err != nil {
			return err
		}
		switch m.Type {
		case ceph.MgrBeaconMessage:
			if m.Priority != 196 {
				return message.ErrFrame
			}
			beacon, _, err := maps.DecodeMgrBeacon(m, 0)
			if err != nil {
				return err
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
				return errors.New("MAuth protocol")
			}
			payload := d.Bytes()
			d.U32()
			if d.Done() != nil || len(payload) < 2 {
				return errors.New("MAuth shape")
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
				reply, err := EncodeRotatingReply(cephx.FromKey(key), keys, gid)
				if err != nil {
					return err
				}
				if err := c.Push(reply); err != nil {
					return err
				}
				continue
			}
			f.Mu.Lock()
			f.Renewals++
			ttl := f.AuthTTL
			f.Mu.Unlock()
			tickets, err := clienttest.Ticket(cephx.FromKey(key), encoded, ceph.EntityTypeAuth, ttl)
			if err != nil {
				return err
			}
			extra, err := extra(cephx.FromKey(key), encoded, ttl)
			if err != nil {
				return err
			}
			result := wire.Encoder{}
			result.U16(0x100)
			result.U32(0)
			result.Raw(tickets)
			result.Bytes(nil)
			result.Bytes(extra)
			if err := c.Push(AuthReplyMessage(gid, 0, result.Data)); err != nil {
				return err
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

// CheckSubscription waits for MMonSubscribe number n (starting at one)
// and checks its complete ordered entry list and empty hostname.
func (f *FakeMon) CheckSubscription(t *testing.T, n int, want ...cephmon.SubscribeItem) {
	t.Helper()
	ctx := Bounded(t)
	for {
		f.Mu.Lock()
		count := 0
		for _, m := range f.Received {
			if m.Type != ceph.SubscribeMessage {
				continue
			}
			count++
			if count == n {
				f.Mu.Unlock()
				got, err := mon.DecodeMonSubscribe(m, 0)
				if err != nil || got.Hostname != "" || !slices.Equal(got.Entries, want) {
					t.Fatalf("MMonSubscribe %d = %+v, %v; want %v with empty hostname", n, got, err, want)
				}
				return
			}
		}
		f.Mu.Unlock()
		select {
		case <-ctx.Done():
			t.Fatalf("missing MMonSubscribe %d", n)
		case <-time.After(time.Millisecond):
		}
	}
}

// MgrMap is an MMgrMap of epoch with active as its active daemon and
// standbys as its standbys.
func MgrMap(epoch uint32, active uint64, available bool, addresses []ceph.Address, standbys ...uint64) message.Message {
	return message.Message{Type: ceph.MgrMapMessage, Front: clienttest.ManagerMap(epoch, active, available, addresses, standbys...)}
}

// ReceivedReports returns the MMonMgrReports received so far.
func (f *FakeMon) ReceivedReports() []message.Message {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return append([]message.Message(nil), f.Reports...)
}

// FakeMonEndpoint is the MON address the role tests dial FakeMon at.
const FakeMonEndpoint = "192.0.2.1:3300"

// CheckMonitorReplacement drops an optional bit from the second handshake
// and checks generation and negotiated features during reconnection.
func CheckMonitorReplacement(t *testing.T, f *FakeMon, snapshot func() (uint64, uint64, bool)) {
	t.Helper()
	first := f.Next(t)
	f.Mu.Lock()
	before := f.ServerFeatures
	after := before &^ (1 << ceph.FeatureNoSrcAddr)
	f.ServerFeatures = after
	f.Mu.Unlock()
	if before == after {
		t.Fatal("expected an optional feature")
	}
	ctx := Bounded(t)
	_ = first.Conn.Close()
	for ctx.Err() == nil {
		generation, features, ready := snapshot()
		switch generation {
		case 1:
			if features != before {
				t.Fatal(generation, features, ready)
			}
		case 2:
			if features != after {
				t.Fatal(generation, features, ready)
			}
			if ready {
				return
			}
		default:
			t.Fatal(generation, features, ready)
		}
		runtime.Gosched()
	}
	t.Fatal(ctx.Err())
}

// SetRelease selects the MON minimum and the matching SERVER_IDENT mask.
// Call it before serving the first connection.
func (f *FakeMon) SetRelease(major byte) {
	f.MonMap = func(int) (uint8, [16]byte) { return major, f.Fsid }
	f.ServerFeatures = clienttest.Profile(major).Supported
}
