package mds

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The MDS role's MGR session and the MDS messenger's MGR command path
// against synthetic peers.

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
	if _, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 0, Addresses: nil}); err == nil {
		t.Fatal("MGR session without a global ID")
	}
	if _, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 99, Addresses: []ceph.Address{{Type: 1, Endpoint: netip.MustParseAddrPort("192.0.2.5:6800")}}}); err == nil {
		t.Fatal("MGR session over a legacy address")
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
		if _, err := schema.Apply(r); err != nil {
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
	if _, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 99, Addresses: []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.5:6800")}}}); err == nil {
		t.Fatal("MGR session after Close")
	}
}

// The MDS messenger's MGR command path: a MGR peer with an MDS service
// ticket gets a lossy command session whose MCommand is decoded and
// answered; other peers of that path are refused.
func TestMDSMessengerCommandPathAnswersTellAndDeliversOtherTypesRaw(t *testing.T) {
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := bound.Addr().(*net.TCPAddr).AddrPort()
	address := ceph.Address{Type: 2, Nonce: 31, Endpoint: endpoint}
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, func(o *Options) {
		o.Addresses = []ceph.Address{{Type: 2, Nonce: 31, Endpoint: endpoint}}
	})
	f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if err := d.SetMessengerName(3); err != nil {
		t.Fatal(err)
	}
	var seen []presence.PeerIdentity
	var mu sync.Mutex
	n, err := d.Serve(MessengerOptions{
		Listener:        bound,
		AuthorizeClient: func(context.Context, ClientIdentity) error { return nil },
		AuthorizeCommand: func(_ context.Context, id presence.PeerIdentity) error {
			mu.Lock()
			seen = append(seen, id)
			mu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ring, _ := clienttest.CredentialKey(t)
	dial := func(c daemontest.OSDPeerConfig) (*daemontest.OSDPeer, error) {
		c.SecretID, c.RingKey, c.Target, c.Service, c.Required = 6, cephx.FromKey(ring), address, ceph.EntityTypeMDS, messenger.RequiredFeatures
		return daemontest.DialOSDPeer(t, endpoint.String(), c)
	}
	// An OSD is not a peer of the MDS messenger, a ticket for the MGR
	// service does not verify against the MDS secrets, and CLIENT sessions
	// require both a clear lossy flag and a nonzero cookie.
	if _, err := dial(daemontest.OSDPeerConfig{Osd: 2, GlobalID: 700}); err == nil {
		t.Fatal("OSD peer admitted")
	}
	if _, err := daemontest.DialOSDPeer(t, endpoint.String(), daemontest.OSDPeerConfig{PeerType: uint8(ceph.EntityTypeMgr), GlobalID: 701, SecretID: 6, RingKey: cephx.FromKey(ring), Target: address, Required: messenger.RequiredFeatures}); err == nil {
		t.Fatal("MGR-service ticket admitted")
	}
	if _, err := dial(daemontest.OSDPeerConfig{Client: true, GlobalID: 702, Cookie: 1}); err == nil {
		t.Fatal("lossy CLIENT admitted")
	}
	if _, err := dial(daemontest.OSDPeerConfig{Client: true, GlobalID: 703, Lossless: true}); err == nil {
		t.Fatal("CLIENT with zero cookie admitted")
	}
	peerMGR, err := dial(daemontest.OSDPeerConfig{PeerType: uint8(ceph.EntityTypeMgr), GlobalID: 99})
	if err != nil {
		r, _ := n.WaitRefusal(ctx, 4)
		t.Fatal(err, r)
	}
	defer cleanuptest.Close(peerMGR.Conn)
	server := wire.NewDecoder(peerMGR.Server.Segments[0])
	codec.DecodeAddresses(server)
	if name := server.U64(); name != 3 {
		t.Fatal("SERVER_IDENT names the messenger name", name)
	}
	server.U64()
	if supported := server.U64(); supported != policy.MDSCommandMgrFeatures {
		t.Fatalf("SERVER_IDENT features %#x", supported)
	}

	peer, err := n.AcceptCommand(ctx)
	if err != nil {
		t.Fatal(err)
	}
	remote := peerMGR.Conn.LocalAddr().(*net.TCPAddr).AddrPort()
	if id := peer.Identity(); id.Remote != remote || id.Entity != "mgr.x" || id.MgrGlobalID != 3 || id.GlobalID != 99 {
		t.Fatalf("peer identity %+v", id)
	}
	if err := peer.Configure(ctx, cephmgr.MgrConfigureData{StatsPeriod: 5}); err == nil {
		t.Fatal("MMgrConfigure sent to an MDS command peer")
	}
	tell := command.TellCommand([16]byte{1}, []string{`{"prefix":"session ls"}`}, []byte("in"))
	tell.Transaction, tell.Sequence = 12, 1
	if err := peerMGR.W.Write(transport.MessageFrame(tell)); err != nil {
		t.Fatal(err)
	}
	openFront := wire.Encoder{}
	openFront.String("x")
	peerMGR.Send(t, 2, ceph.MgrOpenMessage, openFront.Data)
	in, err := peer.Next(ctx)
	if err != nil || in.Command == nil || in.Command.Family != ceph.TellCommandMessage || in.Command.Transaction != 12 || !reflect.DeepEqual(in.Command.Command, []string{`{"prefix":"session ls"}`}) || string(in.Command.Input) != "in" {
		t.Fatalf("MCommand %+v %v", in, err)
	}
	if err := in.Command.Reply(ctx, -13, "denied", []byte("out")); err != nil {
		t.Fatal(err)
	}
	if raw, err := peer.Next(ctx); err != nil || raw.Type != ceph.MgrOpenMessage || raw.Open != nil {
		t.Fatalf("MMgrOpen on the command path %+v %v", raw, err)
	}
	_ = peerMGR.Conn.SetDeadline(time.Now().Add(5 * time.Second))
	for {
		frame, err := peerMGR.R.Read()
		if err != nil {
			t.Fatal(err)
		}
		if frame.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(frame)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := command.CommandReply(m, 1<<20)
		if m.Type != ceph.TellCommandReplyMessage || m.Transaction != 12 || err != nil || decoded.Code != -13 || decoded.Message != "denied" || string(m.Data) != "out" {
			t.Fatalf("MCommandReply %+v %d %q %v", m, decoded.Code, decoded.Message, err)
		}
		break
	}
	// A dialer sees its refusal before the messenger records it, so read
	// all four refusal records before reading State.
	policyRefusals := 0
	for after, refused := uint64(0), 0; refused < 4; {
		r, err := n.WaitRefusal(ctx, after)
		if err != nil {
			t.Fatal("refusal records", refused, err)
		}
		after = r.Sequence
		if r.Refused {
			refused++
			if r.Stage == string(messenger.AcceptIdentification) && errors.Is(r.Err, messenger.ErrSessionPolicy) {
				policyRefusals++
			}
		}
	}
	if policyRefusals != 2 {
		t.Fatalf("got %d session policy refusals, want 2", policyRefusals)
	}
	if st := n.State(); st.CommandPeers != 1 || st.Clients != 0 || st.Peers != 0 || st.Refused < 4 {
		t.Fatalf("messenger state %+v", st)
	}
	// MarkDown does not touch the lossy command session.
	if n.MarkDown([]ceph.Address{{Type: 2, Endpoint: endpoint}}) {
		t.Fatal("MarkDown closed a command session")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 || seen[0].Entity != "mgr.x" || seen[0].MgrGlobalID != 3 || seen[0].Generation != 0 || seen[0].Remote != remote {
		t.Fatalf("authorized peers %+v", seen)
	}
}

// DialManager tries a snapshot of its addresses: a DialContext that changes
// a later entry of the caller's vector while the first candidate fails does
// not change the fallback.
func TestMDSDialManagerTriesTheAddressSnapshot(t *testing.T) {
	f := newFakeMDSMon(t)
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
			return nil, errors.New("refused")
		}
	})
	f.Next(t)
	if err := d.SetMessengerName(0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 99, Addresses: addresses}); err == nil {
		t.Fatal("MGR session over refused addresses")
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(dialed, []string{"192.0.2.6:6800", "192.0.2.7:6800"}) {
		t.Fatalf("dialed %v", dialed)
	}
}
