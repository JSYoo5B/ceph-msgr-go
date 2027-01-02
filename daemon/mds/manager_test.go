package mds

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// fakeMDSMgr is a synthetic MGR accepting the MDS role's MGR sessions.
type fakeMDSMgr struct {
	mu       sync.Mutex
	idents   []daemontest.ClientIdent
	hello    []uint8
	received []message.Message
	conns    chan *daemontest.FakeMonConn
}

func (g *fakeMDSMgr) serve(conn net.Conn, gid uint64) error {
	defer cleanuptest.Close(conn)
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	var ident daemontest.ClientIdent
	cfg := clienttest.Peer{Role: uint8(ceph.EntityTypeMgr), ClientID: gid, ID: 99, ServerFeatures: policy.MDSMgrFeatures,
		HelloEntity:     func(e uint8) { g.mu.Lock(); g.hello = append(g.hello, e); g.mu.Unlock() },
		ClientAddresses: func(a []ceph.Address) { ident.Addresses = a },
		ClientName:      func(n, s, r uint64) { ident.Name, ident.Supported, ident.Required = n, s, r }}
	r, w, err := clienttest.Authenticate(conn, cfg)
	if err != nil {
		return err
	}
	g.mu.Lock()
	g.idents = append(g.idents, ident)
	g.mu.Unlock()
	var sequence uint64
	c := &daemontest.FakeMonConn{Conn: conn, Send: func(m message.Message) error {
		sequence++
		m.Sequence = sequence
		return w.Write(transport.MessageFrame(m))
	}}
	g.conns <- c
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
		g.mu.Lock()
		g.received = append(g.received, m)
		g.mu.Unlock()
	}
}

func TestMDSManagerSessionOpensReportsAndDeliversInOrder(t *testing.T) {
	f := newFakeMDSMon(t)
	peerMGR := &fakeMDSMgr{conns: make(chan *daemontest.FakeMonConn, 4)}
	d := dialTestMDS(t, f, func(o *Options) {
		monitors := o.DialContext
		o.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint != "192.0.2.5:6800" {
				return monitors(ctx, network, endpoint)
			}
			client, peer := net.Pipe()
			peertest.Run(t, peer, func() error { return peerMGR.serve(peer, 50) })
			return client, nil
		}
	})
	f.Next(t)
	if err := d.SetMessengerName(0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 0, Addresses: []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.5:6800")}}}); err == nil || !strings.Contains(err.Error(), "needs the MGR's global ID") {
		t.Fatal("MGR session without a global ID")
	}
	if _, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 99, Addresses: []ceph.Address{{Type: 1, Endpoint: netip.MustParseAddrPort("192.0.2.5:6800")}}}); err == nil || !strings.Contains(err.Error(), "no msgr2 MGR address") {
		t.Fatal("MGR session over a legacy address", err)
	}
	s, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 99, Addresses: []ceph.Address{{Type: 2, Nonce: 3, Endpoint: netip.MustParseAddrPort("192.0.2.5:6800")}}})
	if err != nil {
		t.Fatal(err)
	}
	var c *daemontest.FakeMonConn
	select {
	case c = <-peerMGR.conns:
	case <-ctx.Done():
		t.Fatal("no MGR session")
	}
	peerMGR.mu.Lock()
	hello, idents := append([]uint8(nil), peerMGR.hello...), append([]daemontest.ClientIdent(nil), peerMGR.idents...)
	peerMGR.mu.Unlock()
	want := daemontest.ClientIdent{Addresses: slices.Clone(testMDSAddresses), Name: 0, Supported: policy.MDSMgrFeatures, Required: policy.MDSMgrRequiredFeatures}
	if !reflect.DeepEqual(hello, []uint8{uint8(ceph.EntityTypeMDS)}) || len(idents) != 1 || !reflect.DeepEqual(idents[0], want) {
		t.Fatalf("MGR session identity %v %+v", hello, idents)
	}
	if s.ManagerGlobalID() != 99 || s.Generation() != 1 || s.Features() != policy.MDSMgrFeatures || s.Endpoint() != "192.0.2.5:6800" {
		t.Fatal("session", s.ManagerGlobalID(), s.Generation(), s.Features(), s.Endpoint())
	}

	if err := s.SendOpen(ctx, presence.ManagerOpen{Config: []byte("cfg"), ConfigDefaults: []byte("defaults")}); err != nil {
		t.Fatal(err)
	}
	packed := func(values ...uint64) []byte {
		e, p := wire.Encoder{}, wire.Encoder{}
		for _, v := range values {
			p.U64(v)
		}
		e.Struct(1, 1, p.Data)
		return e.Data
	}
	// A report whose packed values do not match its declarations is
	// refused and its declarations are not recorded as sent.
	if err := s.SendReport(ctx, cephmgr.MgrDaemonReport{DaemonName: "a", Declare: []cephmgr.MgrPerfCounterType{{Path: "mds.x", Type: 2}}, Packed: packed(1, 2)}); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("mismatched report", err)
	}
	if err := s.SendReport(ctx, cephmgr.MgrDaemonReport{DaemonName: "a", Packed: packed()}); err != nil {
		t.Fatal("empty schema report", err)
	}
	// A report the encoder refuses, or one never written, leaves the
	// declarations as they were: a value for a path the MGR never saw
	// declared is still refused.
	badMetric := cephmgr.MgrDaemonReport{DaemonName: "a", Declare: []cephmgr.MgrPerfCounterType{{Path: "mds.x", Type: 2}}, Packed: packed(7), MetricReport: &cephmgr.MgrMetricPayload{Type: 7, Payload: []byte{1, 1, 0, 0, 0, 0}}}
	if err := s.SendReport(ctx, badMetric); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("encoder refusal", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.SendReport(canceled, cephmgr.MgrDaemonReport{DaemonName: "a", Declare: []cephmgr.MgrPerfCounterType{{Path: "mds.x", Type: 2}}, Packed: packed(7)}); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("canceled send", err)
	}
	if err := s.SendReport(ctx, cephmgr.MgrDaemonReport{DaemonName: "a", Packed: packed(7)}); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("an unsent declaration was kept", err)
	}
	if err := s.SendReport(ctx, cephmgr.MgrDaemonReport{DaemonName: "a", Declare: []cephmgr.MgrPerfCounterType{{Path: "mds.x", Type: 2}}, Packed: packed(7)}); err != nil {
		t.Fatal(err)
	}
	if err := s.SendReport(ctx, cephmgr.MgrDaemonReport{DaemonName: "a", Packed: packed(8)}); err != nil {
		t.Fatal("report against the sent declarations", err)
	}
	opens := receivedOf(t, &peerMGR.mu, &peerMGR.received, ceph.MgrOpenMessage, 1)
	open, err := mgr.DecodeMgrDaemonOpen(opens[0], 1<<20)
	if err != nil || open.DaemonName != "a" || open.ServiceName != "" || open.ServiceDaemon || string(open.Config) != "cfg" || string(open.ConfigDefaults) != "defaults" {
		t.Fatalf("MMgrOpen %+v %v", open, err)
	}
	reports := receivedOf(t, &peerMGR.mu, &peerMGR.received, ceph.MgrReportMessage, 3)
	var schema mgr.MgrCounterSchema
	for i, m := range reports {
		r, err := mgr.DecodeMgrDaemonReport(m, 1<<20)
		if err != nil {
			t.Fatal(i, err)
		}
		if _, err := schema.Apply(r, 0); err != nil {
			t.Fatal("the MGR could not read report", i, err)
		}
	}

	configure, err := mgr.EncodeMgrConfigure(cephmgr.MgrConfigureData{StatsPeriod: 5, StatsThreshold: 2}, s.Features(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	closeMessage, err := mgr.MgrClose("svc", "a")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []message.Message{configure, {Type: 0x705, Version: 1, Front: []byte{9}}, {Type: ceph.MgrCommandReplyMessage, Transaction: 17, Version: 1, Front: []byte{7}}, closeMessage} {
		if err := c.Push(m); err != nil {
			t.Fatal(err)
		}
	}
	if m := nextMDS(t, s.Next); m.Peer != uint8(ceph.EntityTypeMgr) || m.MgrConfigure == nil || m.MgrConfigure.StatsPeriod != 5*time.Second || m.MgrConfigure.StatsThreshold != 2 {
		t.Fatalf("MMgrConfigure %+v", m)
	}
	if m := nextMDS(t, s.Next); m.Type != 0x705 || string(m.Front) != "\x09" || m.MgrConfigure != nil || m.MgrClose {
		t.Fatalf("raw message %+v", m)
	}
	if m := nextMDS(t, s.Next); m.Type != ceph.MgrCommandReplyMessage || string(m.Front) != "\x07" {
		t.Fatalf("raw reply %+v", m)
	}
	if m := nextMDS(t, s.Next); !m.MgrClose {
		t.Fatalf("MMgrClose %+v", m)
	}

	// The daemon's Close ends its MGR sessions.
	_ = d.Close()
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("daemon Close left the MGR session")
	}
	if err := s.SendOpen(ctx, presence.ManagerOpen{}); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send after Close", err)
	}
	if _, err := s.Next(ctx); !errors.Is(err, ErrPeerExpired) {
		t.Fatal("next after Close", err)
	}
	if _, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 99, Addresses: []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.5:6800")}}}); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("MGR session after Close", err)
	}
}

// DialManager tries a snapshot of its addresses: a DialContext that changes
// a later entry of the caller's vector while the first candidate fails does
// not change the fallback.
func TestMDSDialManagerTriesTheAddressSnapshot(t *testing.T) {
	f := newFakeMDSMon(t)
	refused := errors.New("refused")
	addresses := []ceph.Address{
		{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.6:6800")},
		{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.7:6800")},
	}
	var mu sync.Mutex
	var dialed []string
	d := dialTestMDS(t, f, func(o *Options) {
		monitors := o.DialContext
		o.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint != "192.0.2.6:6800" && endpoint != "192.0.2.7:6800" && endpoint != "192.0.2.8:6800" {
				return monitors(ctx, network, endpoint)
			}
			mu.Lock()
			dialed = append(dialed, endpoint)
			mu.Unlock()
			addresses[1].Endpoint = netip.MustParseAddrPort("192.0.2.8:6800")
			return nil, refused
		}
	})
	f.Next(t)
	if err := d.SetMessengerName(0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 99, Addresses: addresses}); !errors.Is(err, refused) {
		t.Fatal("MGR dial cause", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(dialed, []string{"192.0.2.6:6800", "192.0.2.7:6800"}) {
		t.Fatalf("dialed %v", dialed)
	}
}
