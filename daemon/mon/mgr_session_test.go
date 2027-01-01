package mon

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

var _ func(*MgrSession, context.Context, MgrOpen) error = (*MgrSession).SendOpen

func monManagerPair(t *testing.T) (context.Context, *MgrSession, *presence.Peer) {
	t.Helper()
	ctx := daemontest.Bounded(t)
	o := daemontest.NewFakeMon(t).Options()
	d, err := mgr.Dial(ctx, mgr.Options{Monitors: o.Monitors, Identity: o.Identity, Key: o.Key, DialContext: o.DialContext})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err = d.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	addrs := []ceph.Address{{Type: 2, Nonce: 31, Endpoint: l.Addr().(*net.TCPAddr).AddrPort()}}
	listener, err := d.Listen(presence.ListenerOptions{Listener: l, Addresses: addrs, Authorize: func(context.Context, presence.PeerIdentity) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	f := newMonRoleFixtureWith(t, 0, monTestKey(t, cephx.AES256K, 0x47), &fixedKeyServer{}, admitMonPeer, func(o *EndpointOptions) {
		o.MaxQueuedMessages = 1
	})
	key, _ := clienttest.CredentialKey(t)
	s, err := f.endpoint.DialManager(ctx, presence.ManagerDial{Addresses: addrs, GlobalID: d.Identity().GlobalID, SecretID: 6, Secret: key})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, s, peer
}

func TestMonMgrSessionCarriesTypedMessages(t *testing.T) {
	ctx, s, p := monManagerPair(t)
	next := func() presence.InboundMessage {
		t.Helper()
		m, err := p.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	for _, service := range []string{"", "mon"} {
		open := MgrOpen{DaemonName: "a", ServiceName: service, Config: []byte{1}, ConfigDefaults: []byte{2}}
		if err := s.SendOpen(ctx, open); err != nil {
			t.Fatal(err)
		}
		if o := next().Open; o == nil || o.DaemonName != "a" || o.ServiceDaemon || o.ServiceName != service || string(o.Config) != "\x01" || string(o.ConfigDefaults) != "\x02" {
			t.Fatal(o)
		}
	}
	if err := p.Configure(ctx, cephmgr.MgrConfigureData{StatsPeriod: 5}); err != nil {
		t.Fatal(err)
	}
	m, err := s.Next(ctx)
	if c, ok := m.Decoded.(cephmgr.Configure); err != nil || !ok || c.StatsPeriod != 5*time.Second {
		t.Fatal(m, err)
	}
	if err := s.SendUpdate(ctx, "a", map[string]string{"hostname": "example"}); err != nil {
		t.Fatal(err)
	}
	if u := next().Update; u == nil || u.DaemonName != "a" || u.ServiceName != "mon" || u.Metadata["hostname"] != "example" {
		t.Fatal(u)
	}
	var packed wire.Encoder
	packed.Struct(1, 1, make([]byte, 8))
	r := cephmgr.MgrDaemonReport{DaemonName: "a", ServiceName: "mon", Packed: packed.Data, HealthMetrics: []cephmgr.MgrHealthMetric{{Value: 19<<32 | 3}}}
	if err := s.SendReport(ctx, r); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal(err)
	}
	r.Declare = []cephmgr.MgrPerfCounterType{{Path: "mon.test", Type: 2}}
	if err := s.SendReport(ctx, r); err != nil {
		t.Fatal(err)
	}
	if v := next().Report; v == nil || v.DaemonName != "a" || len(v.HealthMetrics) != 1 || v.HealthMetrics[0] != r.HealthMetrics[0] {
		t.Fatal(v)
	}
	var wg sync.WaitGroup
	var requests [2]*presence.PeerCommand
	for i := range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := s.Command(ctx, []string{"test"}, []byte{byte(i)})
			var refused *ceph.CommandError
			if (i == 0 && err != nil) || (i == 1 && (!errors.As(err, &refused) || refused.Code != -1)) || res.Code != -int32(i) || res.Message != "reply" || string(res.Data) != string([]byte{byte(i)}) {
				t.Errorf("command %d: %+v %v", i, res, err)
			}
		}()
		requests[i] = next().Command
		if c := requests[i]; c == nil || c.Transaction != uint64(i) || c.FSID != (ceph.FSID{}) {
			t.Fatal(c)
		}
	}
	for _, i := range []int{1, 0} {
		if err := requests[i].Reply(ctx, -int32(i), "reply", requests[i].Input); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	closeMsg, err := mgrproto.MgrClose("mon", "a")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.enqueue(closeMsg); err != nil {
		t.Fatal(err)
	}
	if m, err := s.Next(ctx); err != nil || m.Decoded != (MgrClose{"mon", "a"}) {
		t.Fatal(m, err)
	}
}

func TestMonMgrSessionCommandInterruptedByLoss(t *testing.T) {
	ctx, s, p := monManagerPair(t)
	done := make(chan error, 1)
	go func() { _, err := s.Command(ctx, []string{"test"}, nil); done <- err }()
	if m, err := p.Next(ctx); err != nil || m.Command == nil {
		t.Fatal(m, err)
	}
	_ = p.Close()
	var unknown *messenger.OutcomeUnknownError
	if err := <-done; !errors.As(err, &unknown) {
		t.Fatal(err)
	}
	if _, err := s.Command(ctx, nil, nil); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal(err)
	}
	if len(s.pending) != 0 {
		t.Fatal("pending command after loss")
	}
}

func TestCanceledProxyDropsLateReply(t *testing.T) {
	ctx, s, p := monManagerPair(t)
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := s.Command(wait, []string{"test"}, nil); done <- err }()
	m, err := p.Next(ctx)
	if err != nil || m.Command == nil {
		t.Fatal(m, err)
	}
	cancel()
	var unknown *messenger.OutcomeUnknownError
	if err := <-done; !errors.As(err, &unknown) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := m.Command.Reply(ctx, 0, "late", nil); err != nil {
		t.Fatal(err)
	}
	if err := p.Configure(ctx, cephmgr.MgrConfigureData{StatsPeriod: 2}); err != nil {
		t.Fatal(err)
	}
	if m, err := s.Next(ctx); err != nil || m.Type != ceph.MgrConfigureMessage {
		t.Fatal(m, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) != 0 {
		t.Fatal("pending command after cancellation")
	}
}

func TestPendingProxyLeavesSendSlotForReport(t *testing.T) {
	ctx, s, p := monManagerPair(t)
	done := make(chan error, 1)
	go func() { _, err := s.Command(ctx, []string{"test"}, nil); done <- err }()
	request, err := p.Next(ctx)
	if err != nil || request.Command == nil {
		t.Fatal(request, err)
	}

	// The sole send slot must be reusable before the command is answered.
	var packed wire.Encoder
	packed.Struct(1, 1, nil)
	if err := s.SendReport(ctx, cephmgr.MgrDaemonReport{DaemonName: "a", Packed: packed.Data}); err != nil {
		t.Fatal(err)
	}
	if m, err := p.Next(ctx); err != nil || m.Report == nil || m.Report.DaemonName != "a" {
		t.Fatal(m, err)
	}
	if err := request.Command.Reply(ctx, 0, "ok", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestScopedDialsAndManagerFailures(t *testing.T) {
	first, second := errors.New("first dial"), errors.New("second dial")
	var seen []string
	f := newMonRoleFixtureWith(t, 0, monTestKey(t, cephx.AES256K, 0x47), &fixedKeyServer{}, admitMonPeer, func(o *EndpointOptions) {
		o.Dial = func(_ context.Context, network, address string) (net.Conn, error) {
			seen = append(seen, address)
			if address == "[fe80::1%4]:1234" {
				return nil, first
			}
			return nil, second
		}
	})
	ctx := daemontest.Bounded(t)
	a := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("[fe80::1]:1234"), ScopeID: 4}
	b := a
	b.ScopeID = 7
	if _, err := f.endpoint.dialAddress(ctx, a); !errors.Is(err, first) {
		t.Error(err)
	}
	key, _ := clienttest.CredentialKey(t)
	_, err := f.endpoint.DialManager(ctx, presence.ManagerDial{Addresses: []ceph.Address{{Type: 1, Endpoint: a.Endpoint}, {Type: 2}, a, b}, SecretID: 6, Secret: key})
	if !errors.Is(err, first) || !errors.Is(err, second) || !slices.Equal(seen, []string{"[fe80::1%4]:1234", "[fe80::1%4]:1234", "[fe80::1%7]:1234"}) {
		t.Fatalf("dials %v, causes %v", seen, err)
	}
}

func TestMonManagerContentRefusals(t *testing.T) {
	ctx, s, _ := monManagerPair(t)
	s.maxFrame = 64
	for _, tc := range []struct {
		name       string
		cause, err error
	}{
		{"open", messenger.ErrLimitExceeded, s.SendOpen(ctx, MgrOpen{DaemonName: "a", Config: make([]byte, 65)})},
		{"update", cephmgr.ErrServiceRegistration, s.SendUpdate(ctx, "a", nil)},
		{"schema", ceph.ErrDaemonClientContent, s.SendReport(ctx, cephmgr.MgrDaemonReport{Packed: []byte{1}})},
		{"report size", messenger.ErrLimitExceeded, s.SendReport(ctx, cephmgr.MgrDaemonReport{Packed: []byte{1, 1, 0, 0, 0, 0}})},
	} {
		if !errors.Is(tc.err, tc.cause) || !errors.Is(tc.err, messenger.ErrNotSent) || strings.Count(tc.err.Error(), messenger.ErrNotSent.Error()) != 1 {
			t.Errorf("%s: want one not-sent marker and %v, got %v", tc.name, tc.cause, tc.err)
		}
	}
}
