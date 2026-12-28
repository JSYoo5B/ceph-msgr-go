package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mon"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	monproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TestCephMonPeerSessionIntegration holds the stock bootstrap dial at
// Accept while starting a competing dial or losing SERVER_IDENT. Equal
// nonces make the network-order port decide the race. The stock log
// distinguishes WAIT, replacement and partial reset. Its single queued
// probe and the replies to Go sends must reach one consumer in sequence.
// A separate bootstrap elects the stock member and stops at the first
// proposed transaction, without committing anything on the Go side.
//
//spec:live MON daemon role
//scenario:row mon-role.aes256k.ip4.container.t-monpeersession key=aes256k service=aes256k family=4 stress= runtime=container
//scenario:row mon-role.aes.ip4.crc.container.t-monpeersession key=aes service=aes mode=crc family=4 stress= runtime=container
//scenario:covers Daemon-to-daemon
//scenario:covers Messenger/CephX
//fixture:isolated binds private MON ports and controls the stock bootstrap lifetime
func TestCephMonPeerSessionIntegration(t *testing.T) {
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || testcluster.HostRelay() {
		t.Skip("requires container fixture")
	}
	requireUsableFixture(t, dir)
	for i, name := range []string{"first", "smaller", "larger", "partial", "quorum"} {
		if !t.Run(name, func(t *testing.T) { runMonSession(t, dir, name, uint16(21000+i)) }) {
			return
		}
	}
}

type heldMonListener struct {
	net.Listener
	first net.Conn
}

func (l *heldMonListener) Accept() (net.Conn, error) {
	if c := l.first; c != nil {
		l.first = nil
		return c, nil
	}
	return l.Listener.Accept()
}

// Lose every byte from SERVER_IDENT onward on the first socket. Keep
// the TCP peer unaware of the local break until it sees SESSION_RECONNECT.
type lostMonIdent struct {
	net.Conn
	lost      atomic.Bool
	discarded chan struct{}
}

func (c *lostMonIdent) Write(p []byte) (int, error) {
	if c.lost.Load() {
		select {
		case c.discarded <- struct{}{}:
		default:
		}
		return len(p), nil
	}
	return c.Conn.Write(p)
}
func (c *lostMonIdent) Close() error { return c.SetDeadline(time.Now()) }

func runMonSession(t *testing.T, dir, name string, port uint16) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	addr := func(p uint16) ceph.Address {
		return ceph.Address{Type: 2, Endpoint: netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), p)}
	}
	self, target := addr(port+100), addr(port)
	if name == "smaller" {
		self = addr(port - 100)
	}
	bound, err := net.ListenTCP("tcp4", net.TCPAddrFromAddrPort(self.Endpoint))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(bound)
	mode := integrationConnectionMode(t)
	key, finish := startStockMon(t, ctx, dir, name, self, mode)
	defer finish()
	if err := bound.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatal(err)
	}
	conn, err := bound.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(conn)
	if err := bound.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	held := &heldMonListener{Listener: bound, first: conn}
	lost := &lostMonIdent{Conn: conn, discarded: make(chan struct{}, 2)}
	if name == "partial" {
		held.first = lost
	}
	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		if name == "smaller" || name == "partial" {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-gate:
			case <-ctx.Done():
				_ = c.Close()
				return nil, ctx.Err()
			}
		}
		return c, nil
	}
	endpoint, err := mon.NewEndpoint(mon.EndpointOptions{Rank: 1, KeyServer: &monRoleKeys{}, Addresses: []ceph.Address{self}, ConnectionMode: mode,
		MonSecret: func() (ceph.Key, bool) { return key, true }, MonPeerCaps: mon.PeerCaps{Text: "allow *"}, Dial: dial,
		Authorize: func(_ context.Context, id mon.PeerIdentity) error {
			if id.Entity != "mon." || messenger.LinkKey(id.Addresses) != target {
				return errors.New("unexpected MON identity")
			}
			lost.lost.Store(true)
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(endpoint)
	targets := []ceph.Address{target}
	if name == "larger" {
		if _, err := endpoint.DialMon(ctx, targets); !errors.Is(err, messenger.ErrLinkWait) {
			t.Fatalf("want WAIT, got %v", err)
		}
	}
	type result struct {
		peer *mon.Peer
		err  error
	}
	out := make(chan result, 1)
	if name == "smaller" {
		go func() { p, e := endpoint.DialMon(ctx, targets); out <- result{p, e} }()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	listener, err := endpoint.Listen(held)
	if err != nil {
		t.Fatal(err)
	}
	var peer *mon.Peer
	if name == "smaller" {
		r, e := listener.WaitRefusal(ctx, 0)
		if e != nil || !errors.Is(r.Err, messenger.ErrLosslessRace) {
			t.Fatalf("expected race refusal %+v %v", r, e)
		}
		close(gate)
		got := <-out
		peer, err = got.peer, got.err
	} else {
		peer, err = listener.Accept(ctx)
	}
	if err != nil {
		t.Fatalf("session: %v, listener %+v", err, listener.State())
	}
	if peer.Identity().Dialed != (name == "smaller") {
		t.Fatal("wrong winning direction")
	}
	if name == "quorum" {
		verifyMonQuorum(t, ctx, peer, dir)
		return
	}
	var dropped <-chan struct{}
	if name == "partial" {
		dropped = lost.discarded
	}
	verifyMonQueue(t, ctx, peer, dropped, gate)
}

func verifyMonQueue(t *testing.T, ctx context.Context, p *mon.Peer, dropped <-chan struct{}, gate chan struct{}) {
	partial := dropped != nil
	gen := p.Identity().Generation
	send := func(size int) presence.Send {
		s, err := p.Send(ctx, gen, presence.OutboundMessage{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: make([]byte, size)})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := send(31)
	if partial {
		// The first socket lost both SERVER_IDENT and the first MPing.
		for range 2 {
			select {
			case <-dropped:
			case <-ctx.Done():
				t.Fatal("lost writes", p.State())
			}
		}
		if state := p.State(); state.Unacked != 1 {
			t.Fatalf("first send %+v", state)
		}
		p.Break()
	}
	second := send(47)
	if partial {
		if state := p.State(); state.Queued != 2 {
			t.Fatalf("requeued %+v", state)
		}
		close(gate)
	}
	for _, s := range []presence.Send{first, second} {
		if err := s.Result(ctx); err != nil {
			t.Fatal("ack", err, p.State())
		}
	}
	after := p.State()
	if !after.Ready || after.Queued+after.Unacked != 0 || after.Resets+after.Resumes != 0 || (after.Generation != gen) != partial {
		t.Fatalf("session after sends %+v", after)
	}
	for i, s := range []presence.Send{first, second} {
		want := []uint64{after.Generation}
		if partial && i == 0 {
			want = []uint64{gen, after.Generation}
		}
		writes, more := s.WrittenIn()
		if more != 0 || !slices.Equal(writes, want) || s.AcknowledgedIn() != after.Generation {
			t.Fatalf("send %d writes %v+%d ACK %d want %v", i, writes, more, s.AcknowledgedIn(), want)
		}
	}
	for seq := uint64(1); seq <= 3; seq++ {
		m, err := p.Next(ctx)
		if err != nil || m.Generation != after.Generation || m.Sequence != seq {
			t.Fatalf("delivery %d type %d generation %d sequence %d: %v", seq, m.Type, m.Generation, m.Sequence, err)
		}
		if seq == 1 {
			probe, ok := m.Decoded.(cephmon.MonProbe)
			if !ok || probe.Name != "a" || probe.Op != monproto.MonProbeOpProbe {
				t.Fatalf("expected stock probe, got %d: %v", m.Type, m.DecodeErr)
			}
		} else if m.Type != ceph.PingMessage {
			t.Fatalf("expected ping reply, got %d", m.Type)
		}
	}
	t.Logf("generation %d -> %d, state %+v", gen, after.Generation, p.State())
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if extra, e := p.Next(ctx); !errors.Is(e, messenger.ErrClosed) {
		t.Fatalf("unexpected delivery after close: type %d sequence %d err %v", extra.Type, extra.Sequence, e)
	}
}

func TestStockMonSessionInput(t *testing.T) {
	for _, tc := range []struct {
		mode, profile string
		want          uint16
	}{
		{"secure", "aes", cephx.AES},
		{"secure", "aes256k", cephx.AES256K},
		{"crc", "aes", cephx.AES},
	} {
		t.Run(tc.mode+"/"+tc.profile, func(t *testing.T) {
			t.Setenv("CEPH_MSGR_TEST_KEY_TYPE", tc.profile)
			t.Setenv("CEPH_MSGR_TEST_CONNECTION_MODE", tc.mode)
			self := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:21100")}
			key, data := stockMonSessionInput(t, "first", self, integrationConnectionMode(t))
			var request struct{ Key, Mode string }
			if json.Unmarshal(data, &request) != nil || request.Mode != tc.mode {
				t.Fatal("invalid stock MON session request")
			}
			parsed, err := ceph.ParseKey(request.Key)
			if err != nil || parsed.Type() != tc.want || key.Type() != tc.want {
				t.Fatal("MON peer keys do not match the fixture key type")
			}
		})
	}
}

func stockMonSessionInput(t *testing.T, name string, self ceph.Address, mode messenger.ConnectionMode) (ceph.Key, []byte) {
	t.Helper()
	// Secure sessions also run on releases that only accept AES keys.
	var kind uint16
	switch nativeProfile().KeyType {
	case "aes":
		kind = cephx.AES
	case "aes256k":
		kind = cephx.AES256K
	default:
		t.Fatal("MON peer requires an explicit aes or aes256k key type")
	}
	modeName := "secure"
	if mode == messenger.CRCMode {
		modeName = "crc"
	}
	key, encoded := monRoleKey(t, kind)
	const fsid = "fc17292f-49d2-47cc-abed-c318007c8014"
	data, err := json.Marshal(map[string]string{"address": fmt.Sprintf("v2:%s/0", self.Endpoint), "key": encoded, "fsid": fsid, "id": name, "mode": modeName})
	if err != nil {
		t.Fatal(err)
	}
	return key, data
}

func startStockMon(t *testing.T, ctx context.Context, dir, name string, self ceph.Address, mode messenger.ConnectionMode) (ceph.Key, func()) {
	t.Helper()
	key, data := stockMonSessionInput(t, name, self, mode)
	done := make(chan error, 1)
	go func() {
		done <- testcluster.RequestControlInput(ctx, dir, "mon-session", "mon-session-completed", []testcluster.ControlInput{{Name: "mon-session-input.json", Data: data, Private: true}})
	}()
	return key, func() {
		stop := filepath.Join(dir, "mon-session-stop.json")
		if err := os.WriteFile(stop, []byte("{}"), 0644); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
			return
		}
		if err := os.Remove(stop); err != nil {
			t.Error(err)
		}
		raw, err := os.ReadFile(filepath.Join(dir, "mon-session.json"))
		var counts map[string]int
		if err != nil || json.Unmarshal(raw, &counts) != nil {
			t.Fatal("stock MON log counts", err)
		}
		t.Logf("stock MON %v", counts)
		if name == "quorum" {
			return
		}
		want := map[string]int{"identified": 0, "wait": 0, "lost": 0, "won": 0, "partial": 0, "first": 1, "second": 1, "ping": 2}
		switch name {
		case "first":
			want["identified"] = 1
		case "smaller":
			want["wait"], want["won"] = 1, 1
		case "larger":
			want["identified"], want["lost"] = 1, 1
		case "partial":
			want["partial"] = 1
		}
		if !maps.Equal(counts, want) {
			t.Errorf("stock MON events %v, want %v", counts, want)
		}
	}
}
