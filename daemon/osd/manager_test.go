package osd

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// testManager is a Go MGR daemon of a FakeMon, listening on loopback and
// admitting every peer, for the OSD's MGR session.
func testManager(t *testing.T) (*mgr.Daemon, presence.Listener) {
	t.Helper()
	return testManagerWithLimit(t, 0)
}

func testManagerWithLimit(t *testing.T, limit uint32) (*mgr.Daemon, presence.Listener) {
	t.Helper()
	o := daemontest.NewFakeMon(t).Options()
	d, err := mgr.Dial(context.Background(), mgr.Options{MaxFrameSize: limit, Monitors: o.Monitors, Identity: o.Identity, Key: o.Key, ConnectTimeout: o.ConnectTimeout,
		KeepaliveInterval: o.KeepaliveInterval, KeepaliveTimeout: o.KeepaliveTimeout, DialContext: o.DialContext})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := d.WaitRotatingKeys(daemontest.Bounded(t), 0); err != nil {
		t.Fatal(err)
	}
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := bound.Addr().(*net.TCPAddr).AddrPort()
	l, err := d.Listen(presence.ListenerOptions{Listener: bound, Addresses: []ceph.Address{{Type: 2, Nonce: 31, Endpoint: endpoint}},
		Authorize: func(context.Context, presence.PeerIdentity) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return d, l
}

func TestOSDManagerSessionOpensAndReceivesConfigure(t *testing.T) {
	manager, listener := testManager(t)
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	addresses := listener.State().Advertised
	// The MGR publishes its side before the OSD checks SERVER_IDENT; the
	// OSD then drops the connection.
	if _, err := o.DialManager(daemontest.Bounded(t), presence.ManagerDial{GlobalID: 4243, Addresses: addresses}); !errors.Is(err, messenger.ErrPeerIdentity) {
		t.Fatal("a MGR naming another global ID was admitted")
	}
	stale, err := listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-stale.Done():
	case <-daemontest.Bounded(t).Done():
		t.Fatal("wrong-ID MGR connection remained open")
	}
	s, err := o.DialManager(daemontest.Bounded(t), presence.ManagerDial{GlobalID: manager.Identity().GlobalID, Addresses: addresses})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	if id := peer.Identity(); id.Entity != "osd.3" || id.PeerID != 3 || !reflect.DeepEqual(slices.Clone(id.Addresses), testOSDPublic) {
		t.Fatal("MGR saw", id)
	}
	if err := s.SendOpen(daemontest.Bounded(t), presence.ManagerOpen{Config: []byte("config"), ConfigDefaults: []byte("defaults")}); err != nil {
		t.Fatal(err)
	}
	in, err := peer.Next(daemontest.Bounded(t))
	if err != nil || in.Open == nil || in.Open.DaemonName != "3" || in.Open.ServiceDaemon || in.Open.ServiceName != "" || string(in.Open.Config) != "config" || string(in.Open.ConfigDefaults) != "defaults" {
		t.Fatal("open", in, err)
	}
	if err := peer.Configure(daemontest.Bounded(t), cephmgr.MgrConfigureData{StatsPeriod: 5, StatsThreshold: 2}); err != nil {
		t.Fatal(err)
	}
	c, err := s.Next(daemontest.Bounded(t))
	if err != nil || c.Peer != uint8(ceph.EntityTypeMgr) || c.MgrConfigure == nil || c.MgrConfigure.StatsPeriod != 5*time.Second {
		t.Fatal("configure", c, err)
	}
	// Reports are checked against the session's declarations before they
	// are sent: a stock MGR aborts on packed counters it cannot read.
	packed := func(values ...uint64) []byte {
		e := wire.Encoder{}
		for _, v := range values {
			e.U64(v)
		}
		out := wire.Encoder{}
		out.Struct(1, 1, e.Data)
		return out.Data
	}
	declare := []cephmgr.MgrPerfCounterType{{Version: 3, Path: "osd.op", Type: 2, Priority: 5}}
	for name, r := range map[string]cephmgr.MgrDaemonReport{
		"empty packed":         {DaemonName: "3"},
		"missing value":        {DaemonName: "3", Declare: declare, Packed: packed()},
		"value without a path": {DaemonName: "3", Packed: packed(1)},
	} {
		if err := s.SendReport(daemontest.Bounded(t), r); !errors.Is(err, ceph.ErrDaemonClientContent) {
			t.Fatal(name, err)
		}
	}
	// A report the encoder refuses, or one never written, leaves the
	// declarations as they were: the value of a path the MGR never saw
	// declared is still refused, and the corrected report declares it.
	badMetric := cephmgr.MgrDaemonReport{DaemonName: "3", Declare: declare, Packed: packed(7), MetricReport: &cephmgr.MgrMetricPayload{Type: 7, Payload: []byte{1, 1, 0, 0, 0, 0}}}
	if err := s.SendReport(daemontest.Bounded(t), badMetric); !errors.Is(err, cephmgr.ErrMgrReportContent) {
		t.Fatal("encoder refusal", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.SendReport(canceled, cephmgr.MgrDaemonReport{DaemonName: "3", Declare: declare, Packed: packed(7)}); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("canceled send", err)
	}
	if err := s.SendReport(daemontest.Bounded(t), cephmgr.MgrDaemonReport{DaemonName: "3", Packed: packed(7)}); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("an unsent declaration was kept", err)
	}
	if err := s.SendReport(daemontest.Bounded(t), cephmgr.MgrDaemonReport{DaemonName: "3", Declare: declare, Packed: packed(7)}); err != nil {
		t.Fatal(err)
	}
	if err := s.SendReport(daemontest.Bounded(t), cephmgr.MgrDaemonReport{DaemonName: "3", Packed: packed()}); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("a declared path without its value", err)
	}
	if err := s.SendReport(daemontest.Bounded(t), cephmgr.MgrDaemonReport{DaemonName: "3", Packed: packed(8)}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []uint64{7, 8} {
		in, err := peer.Next(daemontest.Bounded(t))
		if err != nil || in.Report == nil || len(in.Report.Counters) != 1 || in.Report.Counters[0].Path != "osd.op" || in.Report.Counters[0].Value != want {
			t.Fatal("report", in, err)
		}
	}
	// Closing the daemon ends the MGR session and joins it.
	_ = o.Close()
	select {
	case <-s.Done():
	default:
		t.Fatal("MGR session outlived the daemon's Close")
	}
	if _, err := s.Next(daemontest.Bounded(t)); !errors.Is(err, ErrPeerExpired) {
		t.Fatal("after Close", err)
	}
	if err := s.SendOpen(daemontest.Bounded(t), presence.ManagerOpen{}); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send after Close", err)
	}
}

// DialManager tries a snapshot of its addresses: a DialContext that changes
// a later entry of the caller's vector while the first candidate fails does
// not change the fallback.
func TestOSDDialManagerTriesTheAddressSnapshot(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	refused := errors.New("refused")
	addresses := []ceph.Address{
		{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.6:6800")},
		{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.7:6800")},
	}
	var mu sync.Mutex
	var dialed []string
	key, _ := clienttest.CredentialKey(t)
	options := Options{Monitors: []string{daemontest.FakeMonEndpoint}, Identity: "osd.3", Key: key, PublicAddresses: testOSDPublic,
		ConnectTimeout: 2 * time.Second, KeepaliveInterval: 100 * time.Millisecond, KeepaliveTimeout: 30 * time.Second,
		DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint == daemontest.FakeMonEndpoint {
				client, peer := net.Pipe()
				f.Serve(peer)
				return client, nil
			}
			mu.Lock()
			dialed = append(dialed, endpoint)
			mu.Unlock()
			addresses[1].Endpoint = netip.MustParseAddrPort("192.0.2.8:6800")
			return nil, refused
		}}
	o, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = o.Close() })
	if _, err := o.DialManager(daemontest.Bounded(t), presence.ManagerDial{GlobalID: 4243, Addresses: addresses}); !errors.Is(err, refused) {
		t.Fatal("MGR dial cause", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(dialed, []string{"192.0.2.6:6800", "192.0.2.7:6800"}) {
		t.Fatalf("dialed %v", dialed)
	}
}

// Hold the first report at the transport after the MGR handshake.
type heldReportConn struct {
	net.Conn
	armed            atomic.Bool
	entered, release chan struct{}
}

func (c *heldReportConn) Write(b []byte) (int, error) {
	if c.armed.CompareAndSwap(true, false) {
		close(c.entered)
		<-c.release
	}
	return c.Conn.Write(b)
}

type reportWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (w *reportWaitContext) Done() <-chan struct{} {
	w.once.Do(func() { close(w.waiting) })
	return w.Context.Done()
}

func TestSendReportCancellationBehindWriter(t *testing.T) {
	manager, listener := testManager(t)
	f := newFakeOSDMon(t, "3", "3")
	key, _ := clienttest.CredentialKey(t)
	held := &heldReportConn{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(held.release) })
	ctx := daemontest.Bounded(t)
	o, err := Dial(ctx, Options{Monitors: []string{daemontest.FakeMonEndpoint}, Identity: "osd.3", Key: key, PublicAddresses: testOSDPublic, ConnectTimeout: 3 * time.Second,
		DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint == daemontest.FakeMonEndpoint {
				c, p := net.Pipe()
				f.Serve(p)
				return c, nil
			}
			var d net.Dialer
			c, err := d.DialContext(ctx, network, endpoint)
			if err != nil {
				return nil, err
			}
			held.Conn = c
			return held, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(o)
	defer release()
	s, err := o.DialManager(ctx, presence.ManagerDial{GlobalID: manager.Identity().GlobalID, Addresses: listener.State().Advertised})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	held.armed.Store(true)
	r := cephmgr.MgrDaemonReport{DaemonName: "3", Packed: []byte{1, 1, 0, 0, 0, 0}}
	first := make(chan error, 1)
	go func() { first <- s.SendReport(ctx, r) }()
	select {
	case <-held.entered:
	case err := <-first:
		t.Fatal("report did not block", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	base, cancel := context.WithCancel(ctx)
	defer cancel()
	wait := &reportWaitContext{Context: base, waiting: make(chan struct{})}
	second := make(chan error, 1)
	go func() { second <- s.SendReport(wait, r) }()
	select {
	case <-wait.waiting:
	case <-ctx.Done():
		t.Fatal("report did not start a cancellable wait")
	}
	cancel()
	select {
	case err := <-second:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("report waited for a blocked writer")
	}
	release()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if got, err := peer.Next(ctx); err != nil || got.Report == nil {
		t.Fatal(got, err)
	}
}
