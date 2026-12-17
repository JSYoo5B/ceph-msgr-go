package mds

import (
	"context"
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"math"
	"net"
	"net/netip"
	"reflect"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
)

type mdsCommandOutcome struct {
	result CommandResult
	err    error
}

func mdsStartCommand(m *Connection, ctx context.Context) <-chan mdsCommandOutcome {
	done := make(chan mdsCommandOutcome, 1)
	go func() {
		r, e := m.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"raw test"}`), Input: []byte{0, 255}})
		done <- mdsCommandOutcome{r, e}
	}()
	return done
}
func mdsAwaitOutcome(t *testing.T, ctx context.Context, done <-chan mdsCommandOutcome) mdsCommandOutcome {
	t.Helper()
	select {
	case got := <-done:
		return got
	case <-ctx.Done():
		t.Fatal("MDS command did not complete", ctx.Err())
		return mdsCommandOutcome{}
	}
}
func mdsNextPeer(t *testing.T, ctx context.Context, peers <-chan *mdsTestPeer) *mdsTestPeer {
	t.Helper()
	select {
	case peer := <-peers:
		return peer
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}
func mdsCheckSubmission(t *testing.T, m *Connection, sent message.Message, result CommandResult) {
	t.Helper()
	want := CommandSubmission{Transaction: sent.Transaction, GlobalID: m.globalID, ConnectionGeneration: m.generation, Target: m.target}
	if result.Submission != want || sent.Transaction == 0 {
		t.Fatal("MDS local identity lost", result.Submission, want)
	}
}

func TestMDSTargetCacheLimitsAndExplicitNewHandle(t *testing.T) {
	c, peers, ctx, dials := mdsTestClient(t, messenger.SecureMode)
	if client.Of(c).Auth.Services() != ceph.EntityTypeAuth|ceph.EntityTypeMgr|ceph.EntityTypeMDS || refOf(c).options.EnableOSD || refOf(c).options.EnableMDSMaps || c.Snapshot().MDSTicket.Expires.IsZero() {
		t.Fatal("MDS opt-in copied unrelated services or lost ticket metadata")
	}
	target := Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"}
	for _, bad := range []Target{{-1, 0, target.Address}, {7, -1, target.Address}, {7, 0, "192.0.2.1:6805"}, {7, 0, "v1:192.0.2.1:6805/17"}, {7, 0, "host.invalid:6805/17"}, {7, 0, "0.0.0.0:6805/17"}, {7, 0, "[::]:6805/17"}, {7, 0, "[fe80::1%en0]:6805/17"}, {7, 0, "192.0.2.1:6805/4294967296"}} {
		if _, err := Open(ctx, c, bad); err == nil {
			t.Fatal("invalid explicit MDS target admitted", bad)
		}
	}
	if dials.Load() != 0 {
		t.Fatal("invalid MDS target dialed")
	}
	m, err := Open(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	same := target
	same.Address = "192.0.2.1:6805/17"
	shared, err := Open(ctx, c, same)
	if err != nil || shared != m {
		t.Fatal("exact wire target not shared", err)
	}
	changed := target
	changed.Address = "192.0.2.1:6805/18"
	if _, err := Open(ctx, c, changed); !errors.Is(err, ErrTargetChanged) {
		t.Fatal(err)
	}
	nextTarget := target
	nextTarget.FilesystemID = 8
	if _, err := Open(ctx, c, nextTarget); !errors.Is(err, ErrAddressInUse) {
		t.Fatal(err)
	}
	elsewhere := nextTarget
	elsewhere.Address = "192.0.2.1:6806/17"
	if _, err := Open(ctx, c, elsewhere); !errors.Is(err, ErrConnectionLimit) {
		t.Fatal(err)
	}
	first := mdsStartCommand(m, ctx)
	sent := peer.next(t)
	peer.reply(t, sent, 0, "first", nil)
	got := mdsAwaitOutcome(t, ctx, first)
	if got.err != nil {
		t.Fatal(got.err)
	}
	mdsCheckSubmission(t, m, sent, got.result)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-m.Done():
	default:
		t.Fatal("closed MDS handle not terminal")
	}
	second, err := Open(ctx, c, nextTarget)
	if err != nil {
		t.Fatal(err)
	}
	peer2 := mdsNextPeer(t, ctx, peers)
	defer cleanuptest.Close(second)
	pending := mdsStartCommand(second, ctx)
	sent2 := peer2.next(t)
	peer2.reply(t, sent2, 0, "second", nil)
	got2 := mdsAwaitOutcome(t, ctx, pending)
	if got2.err != nil || sent2.Transaction <= sent.Transaction || second.generation <= m.generation || got2.result.Submission.Target != nextTarget {
		t.Fatal(got2, second.generation, m.generation)
	}
	if dials.Load() != 2 {
		t.Fatal("MDS cache unexpectedly dialed", dials.Load())
	}
}

func TestMDSCommandLocalBoundsSlotsCancellationAndClose(t *testing.T) {
	c, m, peer, ctx, dials := mdsTestOpen(t)
	refOf(c).options.MaxFrameSize = 1024
	for _, command := range []ceph.Command{{JSON: []byte(`null`)}, {JSON: []byte(`[]`)}, {JSON: []byte(`{"prefix":7}`)}, {JSON: []byte(`{"prefix":" "}`)}, {JSON: []byte(`{"prefix":"x"}`), Input: make([]byte, 1024)}} {
		result, err := m.Command(ctx, command)
		if err == nil || result.Submission != (CommandSubmission{}) || refOf(c).mdsConns().next.Load() != 0 {
			t.Fatal("invalid command reached admission", result, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if r, e := m.Command(canceled, ceph.Command{}); !errors.Is(e, context.Canceled) || r.Submission != (CommandSubmission{}) {
		t.Fatal(r, e)
	}
	client.Of(c).Calls = make(chan struct{}, 1)
	first := mdsStartCommand(m, ctx)
	sent := peer.next(t)
	waiting, stop := context.WithCancel(ctx)
	second := mdsStartCommand(m, waiting)
	stop()
	unsent := mdsAwaitOutcome(t, ctx, second)
	if !errors.Is(unsent.err, context.Canceled) || unsent.result.Submission != (CommandSubmission{}) || refOf(c).mdsConns().next.Load() != sent.Transaction {
		t.Fatal("slot waiter consumed identity", unsent)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	got := mdsAwaitOutcome(t, ctx, first)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(got.err, &unknown) || !errors.Is(got.err, messenger.ErrClosed) {
		t.Fatal("Close lost sent outcome", got.err)
	}
	mdsCheckSubmission(t, m, sent, got.result)
	if r, e := m.Command(ctx, ceph.Command{Input: make([]byte, 1024)}); !errors.Is(e, messenger.ErrClosed) || r.Submission != (CommandSubmission{}) {
		t.Fatal("closed MDS command processed input", r, e)
	}
	if dials.Load() != 1 {
		t.Fatal("Close caused MDS reconnect")
	}
	select {
	case unexpected := <-peer.requests:
		t.Fatal("queued command was replayed", unexpected)
	default:
	}
}

func TestMDSCommandCancellationConsumesOnlyLocalWait(t *testing.T) {
	c, m, peer, ctx, dials := mdsTestOpen(t)
	operation, cancel := context.WithCancel(ctx)
	first := mdsStartCommand(m, operation)
	sent := peer.next(t)
	cancel()
	got := mdsAwaitOutcome(t, ctx, first)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(got.err, &unknown) || !errors.Is(got.err, context.Canceled) {
		t.Fatal(got.err)
	}
	mdsCheckSubmission(t, m, sent, got.result)
	// A late result is not replay, and cannot complete a later TID.
	peer.reply(t, sent, 0, "late", []byte{1})
	next := mdsStartCommand(m, ctx)
	sent2 := peer.next(t)
	peer.reply(t, sent2, 0, "new", []byte{2})
	fresh := mdsAwaitOutcome(t, ctx, next)
	if fresh.err != nil || fresh.result.Message != "new" || sent2.Transaction <= sent.Transaction || dials.Load() != 1 || refOf(c).mdsConns().next.Load() != sent2.Transaction {
		t.Fatal(fresh, dials.Load())
	}
}

func TestMDSTerminalLossNeverReconnectsOrReplays(t *testing.T) {
	c, m, peer, ctx, dials := mdsTestOpen(t)
	done := mdsStartCommand(m, ctx)
	sent := peer.next(t)
	_ = peer.conn.Close()
	got := mdsAwaitOutcome(t, ctx, done)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(got.err, &unknown) {
		t.Fatal(got.err)
	}
	mdsCheckSubmission(t, m, sent, got.result)
	select {
	case <-m.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := Open(ctx, c, m.target); err == nil {
		t.Fatal("terminal cached MDS handle reopened")
	}
	if _, err := m.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"version"}`)}); err == nil {
		t.Fatal("terminal handle accepted command")
	}
	if dials.Load() != 1 {
		t.Fatal("terminal MDS handle redialed", dials.Load())
	}
	select {
	case replay := <-peer.requests:
		t.Fatal("lost command replayed", replay)
	default:
	}
}

func TestMDSClientCloseJoinsPendingCommand(t *testing.T) {
	c, m, peer, ctx, _ := mdsTestOpen(t)
	pending := mdsStartCommand(m, ctx)
	sent := peer.next(t)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	got := mdsAwaitOutcome(t, ctx, pending)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(got.err, &unknown) || !errors.Is(got.err, messenger.ErrClosed) {
		t.Fatal(got.err)
	}
	mdsCheckSubmission(t, m, sent, got.result)
	select {
	case <-m.Done():
	default:
		t.Fatal("Client.Close returned before MDS terminal")
	}
	if _, err := Open(ctx, c, Target{}); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal(err)
	}
}

func TestMDSTicketRenewalAndGlobalIdentityRetirement(t *testing.T) {
	for _, changedID := range []bool{false, true} {
		t.Run(map[bool]string{false: "renewal", true: "new-global-id"}[changedID], func(t *testing.T) {
			c, m, peer, ctx, dials := mdsTestOpen(t)
			original := c.Snapshot().MDSTicket
			if original.Expires.IsZero() || original.RenewAfter.IsZero() || !c.Snapshot().OSDTicket.Expires.IsZero() {
				t.Fatal("independent MDS ticket unavailable")
			}
			id := uint64(42)
			if changedID {
				id = 99
			}
			// Swap the MON dialer while the supervisor is idle, before any
			// renewal is due, so no reconnect reads it concurrently.
			client.Of(c).Config.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				client, server := net.Pipe()
				peertest.Run(t, server, func() error { return mdsMockMonitorID(server, id) })
				return client, nil
			}
			// Send the command before any renewal is due: once due, the
			// supervisor may install the new identity at any moment.
			var pending <-chan mdsCommandOutcome
			var sent message.Message
			if changedID {
				pending = mdsStartCommand(m, ctx)
				sent = peer.next(t)
			}
			// Force a local renewal due marker, then exercise the actual MON candidate
			// authentication/install path without sleeping or opening another MDS.
			client.Of(c).Mu.Lock()
			expired := connect.CopyAuth(client.Of(c).Auth)
			ticket := expired.Tickets[ceph.EntityTypeMDS]
			ticket.RenewAfter = time.Now().Add(-time.Second)
			expired.Tickets[ceph.EntityTypeMDS] = ticket
			client.Of(c).Auth = expired
			client.Of(c).Mu.Unlock()
			if needed, _, _ := client.Of(c).RenewalState(time.Now()); !needed {
				t.Fatal("MDS ticket omitted from renewal scheduling")
			}
			// Only the supervisor reconnects after bootstrap (see be968a3): a
			// direct connectMonitor call races its renewal of the due ticket and
			// can retire this candidate. Fail the MON session to drive renewal.
			client.Of(c).Mu.Lock()
			first := client.Of(c).Mon
			client.Of(c).Mu.Unlock()
			first.Fail(errors.New("test: force supervised MON renewal"))
			for {
				now := c.Snapshot()
				if now.GlobalID == id && !now.MDSTicket.Expires.IsZero() && now.MDSTicket.RenewAfter.After(ticket.RenewAfter) {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("supervised MON renewal", ctx.Err(), now)
				case <-time.After(time.Millisecond):
				}
			}
			if changedID {
				got := mdsAwaitOutcome(t, ctx, pending)
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(got.err, &unknown) || !errors.Is(got.err, ErrIdentityChanged) {
					t.Fatal(got.err)
				}
				mdsCheckSubmission(t, m, sent, got.result)
				select {
				case <-m.Done():
				default:
					t.Fatal("old MDS identity not terminal")
				}
				if _, err := Open(ctx, c, m.target); !errors.Is(err, ErrIdentityChanged) {
					t.Fatal(err)
				}
			} else {
				done := mdsStartCommand(m, ctx)
				request := peer.next(t)
				peer.reply(t, request, 0, "after renewal", nil)
				got := mdsAwaitOutcome(t, ctx, done)
				if got.err != nil || got.result.Submission.GlobalID != 42 {
					t.Fatal(got)
				}
			}
			if dials.Load() != 1 {
				t.Fatal("MON renewal automatically reopened MDS", dials.Load())
			}
		})
	}
}

func TestMDSMonotonicIdentityExhaustionAndOptionBounds(t *testing.T) {
	for _, limit := range []int{-1, 1025} {
		if _, err := control.Dial(context.Background(), control.Options{Monitors: []string{"192.0.2.1:3300"}, MaxMDSConnections: limit}); err == nil {
			t.Fatal(limit)
		}
	}
	c, peers, ctx, dials := mdsTestClient(t, messenger.SecureMode)
	client.Of(c).Mu.Lock()
	refOf(c).mdsConns().conns.Generation = math.MaxUint64
	client.Of(c).Mu.Unlock()
	if _, err := Open(ctx, c, Target{7, 0, "192.0.2.1:6805/17"}); err == nil || dials.Load() != 0 {
		t.Fatal("generation exhausted but dialed", err)
	}
	client.Of(c).Mu.Lock()
	refOf(c).mdsConns().conns.Generation = 0
	client.Of(c).Mu.Unlock()
	m, err := Open(ctx, c, Target{7, 0, "192.0.2.1:6805/17"})
	if err != nil {
		t.Fatal(err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	refOf(c).mdsConns().next.Store(math.MaxUint64)
	result, err := m.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"version"}`)})
	var unknown *messenger.OutcomeUnknownError
	if err == nil || errors.As(err, &unknown) || result.Submission.Transaction != 0 {
		t.Fatal("TID exhaustion not a known unsent outcome", result, err)
	}
	select {
	case request := <-peer.requests:
		t.Fatal("exhausted TID sent request", request)
	default:
	}
	disabled := controltest.Dial(t, ctx, controltest.Options(t, 20, [16]byte{1}))
	if _, err := Open(ctx, disabled, Target{}); !errors.Is(err, ErrDisabled) {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(disabled.Snapshot().MDSTicket, control.TicketState{}) {
		t.Fatal("disabled MDS exposed ticket")
	}
}

func TestMDSSetupContextAndConcurrentSlotOwnership(t *testing.T) {
	for _, closing := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel-setup", true: "client-close"}[closing], func(t *testing.T) {
			c, _, ctx, _ := mdsTestClient(t, messenger.SecureMode)
			started := make(chan struct{})
			client.Of(c).Config.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			setup, cancel := context.WithCancel(ctx)
			defer cancel()
			first := make(chan error, 1)
			target := Target{7, 0, "192.0.2.1:6805/0"}
			go func() { _, err := Open(setup, c, target); first <- err }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if _, err := Open(ctx, c, Target{8, 0, "192.0.2.1:6806/0"}); !errors.Is(err, ErrConnectionLimit) {
				t.Fatal("setup did not retain its slot", err)
			}
			waiter, stop := context.WithCancel(ctx)
			stop()
			if _, err := Open(waiter, c, target); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if closing {
				_ = c.Close()
			} else {
				cancel()
			}
			select {
			case err := <-first:
				want := context.Canceled
				if closing {
					want = messenger.ErrClosed
				}
				if !errors.Is(err, want) {
					t.Fatal(err, want)
				}
			case <-ctx.Done():
				t.Fatal("setup not joined", ctx.Err())
			}
			client.Of(c).Mu.Lock()
			count := refOf(c).mdsConns().conns.Len()
			client.Of(c).Mu.Unlock()
			if count != 0 {
				t.Fatal("failed setup retained slot", count)
			}
		})
	}
	c, peers, ctx, _ := mdsTestClient(t, messenger.SecureMode)
	setup, cancel := context.WithCancel(ctx)
	m, err := Open(setup, c, Target{7, 0, "192.0.2.1:6805/0"})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	peer := mdsNextPeer(t, ctx, peers)
	done := mdsStartCommand(m, ctx)
	sent := peer.next(t)
	peer.reply(t, sent, 0, "setup context ended", nil)
	if got := mdsAwaitOutcome(t, ctx, done); got.err != nil {
		t.Fatal("setup lifetime closed established MDS", got.err)
	}
}

func TestMDSPublicFreshAdmissionRejectsRankNonceAndLossy(t *testing.T) {
	for _, kind := range []string{"rank", "nonce", "lossy", "authentication-global-id"} {
		t.Run(kind, func(t *testing.T) {
			c, _, ctx, _ := mdsTestClient(t, messenger.SecureMode)
			var attempts int
			client.Of(c).Config.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				attempts++
				client, server := net.Pipe()
				cfg := clienttest.Peer{Role: 2, ID: 0}
				switch kind {
				case "rank":
					cfg.ID = 9
				case "nonce":
					cfg.Addresses = []ceph.Address{{Type: 2, Nonce: 18, Endpoint: netip.MustParseAddrPort("192.0.2.1:6805")}}
				case "lossy":
					cfg.Payload = func(tag transport.Tag, p []byte) []byte {
						if tag == transport.ServerIdent {
							p = append([]byte(nil), p...)
							binary.LittleEndian.PutUint64(p[len(p)-16:], 1)
						}
						return p
					}
				case "authentication-global-id":
					cfg.Payload = func(tag transport.Tag, p []byte) []byte {
						if tag == transport.AuthDone {
							p = append([]byte(nil), p...)
							binary.LittleEndian.PutUint64(p, 99)
						}
						return p
					}
				}
				peertest.Run(t, server, func() error {
					defer cleanuptest.Close(server)
					_, _, err := clienttest.Authenticate(server, cfg)
					return err
				})
				return client, nil
			}
			if m, err := Open(ctx, c, Target{7, 0, "192.0.2.1:6805/17"}); err == nil || m != nil || attempts != 1 {
				t.Fatal("fresh MDS mismatch admitted or retried", m, err, attempts)
			}
			client.Of(c).Mu.Lock()
			count := refOf(c).mdsConns().conns.Len()
			client.Of(c).Mu.Unlock()
			if count != 0 {
				t.Fatal("refused fresh MDS retained slot", count)
			}
		})
	}
}
