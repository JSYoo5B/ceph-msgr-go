package osd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The OSD role against Go peers: a synthetic MON (FakeMon), the MGR
// role's presence.Listener as the MGR and another Daemon as the heartbeat
// peer. They share the Go codecs and CephX implementation, so these tests
// check identity, routing, lifetime and cleanup, not wire compatibility;
// the native vectors in internal/proto/osd and the native integration tests
// cover that.

// osdServiceTickets issues the extra tickets of an OSD daemon: MGR and OSD
// service tickets whose blobs are real ticket info for osd.<entity>, sealed
// with the fake MON's rotating secret 5, and an opaque MON ticket.
func osdServiceTickets(entity string) func(cephx.Key, []byte, time.Duration) ([]byte, error) {
	return func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error) {
		if ttl == 0 {
			ttl = time.Hour
		}
		out := wire.Encoder{}
		out.U8(1)
		out.U32(3)
		for _, service := range []uint32{ceph.EntityTypeMgr, ceph.EntityTypeOSD, ceph.EntityTypeMon} {
			e := wire.Encoder{}
			e.U8(1)
			e.Raw(encoded)
			e.U32(uint32(ttl / time.Second))
			e.U32(uint32(ttl % time.Second))
			encrypted, err := key.Seal(4, e.Data)
			if err != nil {
				return nil, err
			}
			blob := wire.Encoder{}
			blob.U8(1)
			blob.U64(5)
			ticket, err := daemontest.PeerTicketInfo(key, encoded, ceph.EntityTypeOSD, entity, 4242)
			if err != nil {
				return nil, err
			}
			blob.Bytes(ticket)
			out.U32(service)
			out.U8(1)
			out.Bytes(encrypted)
			out.U8(0)
			out.Bytes(blob.Data)
		}
		return out.Data, nil
	}
}

func newFakeOSDMon(t *testing.T, id, ticketEntity string) *daemontest.FakeMon {
	f := daemontest.NewFakeMon(t)
	f.Entity, f.Name, f.Services = ceph.EntityTypeOSD, id, cephx.OSDDaemonServices
	f.ExtraTickets = osdServiceTickets(ticketEntity)
	f.ServerFeatures = policy.OSDMonFeatures
	return f
}

var testOSDPublic = []ceph.Address{{Type: 2, Nonce: 1234, Endpoint: netip.MustParseAddrPort("192.0.2.40:6800")}, {Type: 1, Nonce: 1234, Endpoint: netip.MustParseAddrPort("192.0.2.40:6801")}}

func dialTestOSDDaemon(t *testing.T, f *daemontest.FakeMon, id string, methods ...messenger.Compression) *Daemon {
	t.Helper()
	return dialOSDWithLimit(t, f, id, 0, methods...)
}

func dialOSDWithLimit(t *testing.T, f *daemontest.FakeMon, id string, limit uint32, methods ...messenger.Compression) *Daemon {
	t.Helper()
	key, _ := clienttest.CredentialKey(t)
	options := Options{MaxFrameSize: limit, Compression: methods, Monitors: []string{daemontest.FakeMonEndpoint}, Identity: "osd." + id, Key: key, PublicAddresses: testOSDPublic,
		ConnectTimeout: 2 * time.Second, KeepaliveInterval: 100 * time.Millisecond, KeepaliveTimeout: 30 * time.Second,
		DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint == daemontest.FakeMonEndpoint {
				client, peer := net.Pipe()
				f.Serve(peer)
				return client, nil
			}
			var d net.Dialer
			return d.DialContext(ctx, network, endpoint)
		}}
	o, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = o.Close() })
	return o
}

func TestDialOSDDaemonRefusesInvalidIdentities(t *testing.T) {
	key, _ := clienttest.CredentialKey(t)
	base := Options{Monitors: []string{daemontest.FakeMonEndpoint}, Key: key}
	for _, tc := range []struct {
		name, identity string
		addresses      []ceph.Address
		want           string
	}{
		{"not an OSD", "mgr.x", testOSDPublic, "identity must be osd.<id>"},
		{"leading zero", "osd.07", testOSDPublic, "identity must be osd.<id>"},
		{"negative", "osd.-1", testOSDPublic, "identity must be osd.<id>"},
		{"no address", "osd.1", nil, "address vector needs 1 to 16 addresses"},
		{"blank address", "osd.1", []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("0.0.0.0:6800")}}, "address needs type 1 or 2 and a specific endpoint"},
		{"bad address type", "osd.1", []ceph.Address{{Type: 3, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")}}, "address needs type 1 or 2 and a specific endpoint"},
	} {
		options := base
		options.Identity, options.PublicAddresses = tc.identity, tc.addresses
		options.DialContext = func(context.Context, string, string) (net.Conn, error) {
			t.Error(tc.name, "dialed")
			return nil, errors.New("unexpected dial")
		}
		if d, err := Dial(daemontest.Bounded(t), options); d != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatal(tc.name, err, "want", tc.want)
		}
	}
}

func TestOSDDaemonPresentsItsIdentityAndRelaysControlMessages(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	if id := o.Identity(); id.Entity != "osd.3" || id.ID != 3 || id.GlobalID != 4242 {
		t.Fatal("identity", id)
	}
	m, err := o.Monitor(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	conn := f.Next(t)
	f.Mu.Lock()
	hello, idents := append([]uint8(nil), f.Hello...), append([]daemontest.ClientIdent(nil), f.Idents...)
	f.Mu.Unlock()
	if len(hello) == 0 || hello[0] != uint8(ceph.EntityTypeOSD) || len(idents) == 0 || !reflect.DeepEqual(idents[0].Addresses, testOSDPublic) {
		t.Fatal("presented identity", hello, idents)
	}
	if o.State().Monitor.Features == 0 || m.Features() == 0 {
		t.Fatal("no negotiated features")
	}
	down := cephosd.OSDMarkMeDown{PaxosVersion: 41, FSID: f.Fsid, TargetOSD: 3, TargetAddrs: testOSDPublic, Epoch: 41, RequestAck: true}
	if err := m.SendMarkMeDown(daemontest.Bounded(t), down); err != nil {
		t.Fatal(err)
	}
	if err := m.SendFull(daemontest.Bounded(t), cephosd.OSDFull{PaxosVersion: 41, MapEpoch: 41, State: 2}); err != nil {
		t.Fatal(err)
	}
	want, _ := osdproto.EncodeOSDMarkMeDown(down, 1<<20)
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.Mu.Lock()
		got := append([]message.Message(nil), f.Received...)
		f.Mu.Unlock()
		var types []uint16
		for _, m := range got {
			if m.Type != ceph.SubscribeMessage {
				types = append(types, m.Type)
			}
		}
		if len(types) == 2 {
			if types[0] != ceph.OSDMarkMeDownMessage || types[1] != ceph.OSDFullMessage {
				t.Fatal("sent types", types)
			}
			for _, m := range got {
				if m.Type == ceph.OSDMarkMeDownMessage && (string(m.Front) != string(want.Front) || m.Version != 4 || m.CompatVersion != 3) {
					t.Fatal("MOSDMarkMeDown differs from the encoder")
				}
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("MON received", types)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The MON's echo is decoded; an unknown type is delivered raw, in order.
	if err := conn.Push(want); err != nil {
		t.Fatal(err)
	}
	if err := conn.Push(message.Message{Type: 999, Version: 3, CompatVersion: 1, Front: []byte{7}}); err != nil {
		t.Fatal(err)
	}
	echo, err := m.Next(daemontest.Bounded(t))
	if err != nil || echo.Peer != uint8(ceph.EntityTypeMon) || echo.MarkMeDown == nil || !reflect.DeepEqual(*echo.MarkMeDown, down) {
		t.Fatal("echo", echo, err)
	}
	raw, err := m.Next(daemontest.Bounded(t))
	if err != nil || raw.Type != 999 || string(raw.Front) != "\x07" || raw.MarkMeDown != nil {
		t.Fatal("raw", raw, err)
	}
	// A malformed message of a decoded type ends the session; the handle
	// then reports the end and refuses sends without writing.
	if err := conn.Push(message.Message{Type: ceph.OSDScrub2Message, Version: 1, CompatVersion: 1, Front: []byte{1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Next(daemontest.Bounded(t)); !errors.Is(err, ErrMonitorExpired) {
		t.Fatal("after malformed MOSDScrub2", err)
	}
	if err := m.SendFull(daemontest.Bounded(t), cephosd.OSDFull{}); !errors.Is(err, ErrMonitorExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send through an ended session", err)
	}
	// The daemon reconnects with the same identity and sends nothing on
	// the consumer's behalf.
	next, err := o.Monitor(daemontest.Bounded(t))
	if err != nil || next.Generation() <= m.Generation() {
		t.Fatal("replacement session", err)
	}
}

func TestOSDDaemonRefusesContentThePinnedEncoderCannotWrite(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	m, err := o.Monitor(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.SendBoot(daemontest.Bounded(t), cephosd.OSDBoot{Superblock: []byte{11, 5, 9, 0, 0, 0}}); !errors.Is(err, cephosd.ErrOSDControlContent) {
		t.Fatal("truncated superblock", err)
	}
	pg := ceph.PGID{Pool: 1, Seed: 2}
	if err := m.SendPGTemp(daemontest.Bounded(t), cephosd.OSDPGTemp{PGTemp: []cephosd.PGTempEntry{{PG: pg}, {PG: pg}}}); !errors.Is(err, cephosd.ErrOSDControlContent) {
		t.Fatal("duplicate pg_temp key", err)
	}
}

// TestOSDControlKeepsEveryRawSegment delivers a message of a type the
// library does not decode with all three segments, as owned copies.
func TestOSDControlKeepsEveryRawSegment(t *testing.T) {
	m := message.Message{Type: 0x7fff, Version: 2, CompatVersion: 1, Front: []byte("front"), Middle: []byte("middle"), Data: []byte("data")}
	out, err := decodeOSDControl(m, uint8(ceph.EntityTypeMon), 1, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	m.Front[0], m.Middle[0], m.Data[0] = 'x', 'x', 'x'
	if string(out.Front) != "front" || string(out.Middle) != "middle" || string(out.Data) != "data" || out.Version != 2 || out.CompatVersion != 1 {
		t.Fatalf("delivered %+v", out)
	}
}

func TestOSDSharedEncoderRefusalsAreOSDControlContent(t *testing.T) {
	if err := osdContent(nil); err != nil {
		t.Fatal(err)
	}
	_, err := mon.SubscribeItems([]cephmon.SubscribeItem{{What: "osdmap"}, {What: "osdmap"}}, "", 0)
	if err := osdContent(err); !errors.Is(err, cephosd.ErrOSDControlContent) || !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("subscribe refusal", err)
	}
	_, err = mgrproto.EncodeMgrDaemonOpen("3", "", make([]byte, 1024), nil, 1024)
	if err := osdContent(err); !errors.Is(err, cephosd.ErrOSDControlContent) {
		t.Fatal("open refusal", err)
	}
}

func TestMonitorStateDuringReplacement(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	d := dialTestOSDDaemon(t, f, "3")
	daemontest.CheckMonitorReplacement(t, f, func() (uint64, uint64, bool) {
		m := d.State().Monitor
		return m.Generation, m.Features, m.Ready
	})
}

func TestRejectV1PeerTargets(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	key, _ := clienttest.CredentialKey(t)
	var attempts atomic.Int32
	o, err := Dial(t.Context(), Options{Monitors: []string{daemontest.FakeMonEndpoint}, Identity: "osd.3", Key: key, PublicAddresses: testOSDPublic,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if address != daemontest.FakeMonEndpoint {
				attempts.Add(1)
				return nil, errors.New("unexpected dial")
			}
			c, p := net.Pipe()
			f.Serve(p)
			return c, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(o)
	cluster, err := o.Cluster(ClusterOptions{Addresses: testOSDPublic})
	if err != nil {
		t.Fatal(err)
	}
	v1 := testOSDPublic[1]
	for name, dial := range map[string]func() error{
		"heartbeat": func() error {
			_, err := o.DialHeartbeat(t.Context(), HeartbeatBack, 1, v1, []ceph.Address{v1})
			return err
		},
		"cluster": func() error { _, err := cluster.Dial(t.Context(), []ceph.Address{v1}); return err },
	} {
		t.Run(name, func(t *testing.T) {
			if err := dial(); err == nil || !strings.Contains(err.Error(), "msgr2") || attempts.Load() != 0 {
				t.Fatal(err)
			}
		})
	}
}

func TestDaemonMinimumRelease(t *testing.T) {
	for _, major := range []byte{19, 20, 21} {
		t.Run(fmt.Sprint(major), func(t *testing.T) {
			f := newFakeOSDMon(t, "3", "3")
			f.SetRelease(major)
			d, err := Dial(daemontest.Bounded(t), Options{Monitors: f.Options().Monitors, Key: f.Options().Key, Identity: "osd.3", PublicAddresses: testOSDPublic, DialContext: f.Options().DialContext})
			if d != nil {
				defer func() { _ = d.Close() }()
			}
			if major < 20 {
				if !errors.Is(err, ceph.ErrRelease) || d != nil {
					t.Fatal("unsupported MON minimum", err)
				}
				return
			}
			if err != nil || d.Identity().GlobalID != f.Gids[0] {
				t.Fatal("daemon admission", err)
			}
		})
	}
}
