package mds

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// lostCephFSSession opens a CephFS session, then simulates an MDS restart:
// the transport dies and the resume attempt is answered with RESET.
func lostCephFSSession(t *testing.T, maxFrame uint32) (*control.Client, *Session, <-chan *mdsTestPeer, context.Context) {
	t.Helper()
	return lostSessionOn(t, maxFrame, 20, 20, 20)
}
func lostSessionOn(t *testing.T, maxFrame uint32, mon, initial, replacement byte) (*control.Client, *Session, <-chan *mdsTestPeer, context.Context) {
	t.Helper()
	c, peers, ctx := cephfsCluster(t, mon, func(peer *mdsTestPeer, dial int) {
		peer.serverFeatures = clienttest.Profile(initial).Supported
		if dial > 1 {
			peer.reconnect = resetResume
			peer.serverFeatures = clienttest.Profile(replacement).Supported
		}
	}, nil)
	if maxFrame != 0 {
		refOf(c).options.MaxFrameSize = maxFrame
	}
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
	if err != nil {
		t.Fatal(err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	pending := mdsStartSession(m, ctx, SessionOptions{Metadata: map[string]string{"uuid": "original"}, RenewInterval: time.Hour})
	peer.next(t)
	peer.send(t, sessionMessage(cephmds.SessionOpen, 0, nil, 0, false, clienttest.Profile(initial)))
	opened := <-pending
	if opened.err != nil {
		t.Fatal(opened.err)
	}
	mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	_ = peer.conn.Close()
	select {
	case <-opened.session.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if opened.session.Status().State != SessionLost || opened.session.Err() == nil {
		t.Fatal("restart did not lose the session", opened.session.Status())
	}
	mdsNextPeer(t, ctx, peers) // the RESET resume attempt
	// The failed handle stays cached until closed; the caller closes it
	// before opening the new incarnation of the same filesystem rank.
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	return c, opened.session, peers, ctx
}

func TestCephFSReconnectSessionAfterMDSRestart(t *testing.T) {
	c, lost, peers, ctx := lostCephFSSession(t, 0)
	lost.mu.Lock()
	lost.extendedCaps = true
	lost.mu.Unlock()
	newTarget := Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/0"}
	m, err := Open(ctx, c, newTarget)
	if err != nil {
		t.Fatal("new MDS incarnation refused", err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	state := ReconnectState{
		Caps:   []cephmds.CapReconnect{{Ino: 0x10000000001, CapID: 5, Wanted: 0x55, Issued: 0x55, SnapRealm: 1, PathBase: 1, Path: "f", Flock: []byte{0, 0, 0, 0}}, {Ino: 1, CapID: 4, Wanted: 1, Issued: 1, SnapRealm: 1}},
		Realms: []cephmds.RealmReconnect{{Ino: 1, Seq: 1}},
	}
	// A replacement that supports MULTI_RECONNECT cannot add the bit
	// to the previous OPEN. Use the next valid reconnect as a wire barrier.
	lost.mu.Lock()
	original := lost.open.SupportedFeatures
	lost.open.SupportedFeatures = append([]byte(nil), original...)
	const bit = ceph.CephFSFeatureMultiReconnect
	lost.open.SupportedFeatures[bit/8] &^= 1 << (bit % 8)
	lost.mu.Unlock()
	if s, calls, err := m.ReconnectSession(ctx, lost, ReconnectState{}, SessionOptions{RenewInterval: time.Hour}); s != nil || calls != nil || !errors.Is(err, ErrRequestFeatures) {
		t.Fatal("missing MULTI_RECONNECT", s, calls, err)
	}
	lost.mu.Lock()
	lost.open.SupportedFeatures = original
	lost.mu.Unlock()
	pending := make(chan mdsSessionOpenResult, 1)
	go func() {
		s, _, err := m.ReconnectSession(ctx, lost, state, SessionOptions{RenewInterval: time.Hour})
		pending <- mdsSessionOpenResult{s, err}
	}()
	sent := peer.next(t)
	caps, realms, more, err := mdsproto.DecodeReconnect(sent, 0)
	if err != nil || more || len(caps) != 2 || caps[0].Ino != 1 || !reflect.DeepEqual(realms, state.Realms) || sent.Version != 5 || sent.CompatVersion != 4 {
		t.Fatal("reconnect wire", caps, realms, more, err)
	}
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
	got := <-pending
	if got.err != nil {
		t.Fatal(got.err)
	}
	if _, err := got.session.Reclaim(ctx, "original"); !errors.Is(err, ErrReclaimSelf) {
		t.Fatal("reconnected session accepted its own uuid", err)
	}
	status := got.session.Status()
	if status.State != SessionOpen || status.ReconnectedFrom != lost.Status().Generation || status.Generation <= lost.Status().Generation || status.PushSequence != 0 || status.Target != newTarget {
		t.Fatal("reconnected status", status)
	}
	if renew := mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps); renew.Sequence != 1 {
		t.Fatal("reconnected session renewal", renew)
	}
	if err := got.session.SendCaps(ctx, capOutcomeUpdate(), 9); err != nil {
		t.Fatal(err)
	}
	if next := peer.next(t); next.Type != ceph.ClientCapsMessage || next.Version != 13 {
		t.Fatal("lost capability layout on reconnect", next)
	}
}

// Check the outbound header after processing the replacement rank's first
// capability push. Before that push the old layout is still in effect.
func TestCephFSReconnectAdoptsFirstCapabilityLayout(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		initial, replacement byte
	}{
		{"squid_to_umbrella", 19, 21}, {"umbrella_to_squid", 21, 19},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, lost, peers, ctx := lostSessionOn(t, 0, 21, tc.initial, tc.replacement)
			lost.mu.Lock()
			lost.extendedCaps = tc.initial == 21
			lost.mu.Unlock()
			conn, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/0"})
			if err != nil {
				t.Fatal(err)
			}
			peer := mdsNextPeer(t, ctx, peers)
			pending := make(chan mdsSessionOpenResult, 1)
			go func() {
				s, _, err := conn.ReconnectSession(ctx, lost, ReconnectState{}, SessionOptions{RenewInterval: time.Hour})
				pending <- mdsSessionOpenResult{s, err}
			}()
			if _, _, _, err := mdsproto.DecodeReconnect(peer.next(t), 0); err != nil {
				t.Fatal(err)
			}
			peer.send(t, sessionMessage(cephmds.SessionOpen, 0, nil, 0, false, clienttest.Profile(tc.replacement)))
			var got mdsSessionOpenResult
			select {
			case got = <-pending:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if got.err != nil {
				t.Fatal(got.err)
			}
			mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
			update := capOutcomeUpdate()
			grant := cephmds.Caps{Op: cephmds.CapOpGrant, Ino: update.Ino, CapID: update.CapID, Seq: 1, Caps: update.Caps, Files: -1, Subdirs: -1}
			if tc.replacement == 21 {
				grant.SubvolumeID = new(uint64)
			}
			push := mdsproto.EncodeCaps(grant, 0)
			peer.send(t, push)
			if event, err := got.session.Next(ctx); err != nil || event.Caps == nil || event.Caps.Ino != grant.Ino {
				t.Fatal("replacement grant", event, err)
			}
			if err := got.session.SendCaps(ctx, update, 9); err != nil {
				t.Fatal(err)
			}
			if next := peer.next(t); next.Type != ceph.ClientCapsMessage || next.Version != push.Version || next.Transaction != 9 {
				t.Fatalf("after v%d grant got type %d v%d tid %d", push.Version, next.Type, next.Version, next.Transaction)
			}
		})
	}
}

func TestCephFSReconnectDeniedAndSplit(t *testing.T) {
	c, lost, peers, ctx := lostCephFSSession(t, 4096)
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/0"})
	if err != nil {
		t.Fatal(err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	state := ReconnectState{MaxMessageSize: 1024}
	for i := range 6 {
		state.Caps = append(state.Caps, cephmds.CapReconnect{Ino: uint64(0x10000000000 + i), CapID: uint64(i + 1), Path: strings.Repeat("p", 300)})
	}
	state.Realms = []cephmds.RealmReconnect{{Ino: 1, Seq: 1}}
	for _, limit := range []uint32{1023, 4097} {
		invalid := state
		invalid.MaxMessageSize = limit
		if opened, calls, err := m.ReconnectSession(ctx, lost, invalid, SessionOptions{RenewInterval: time.Hour}); !errors.Is(err, messenger.ErrLimitExceeded) || opened != nil || len(calls) != 0 {
			t.Fatal("invalid fragment limit admitted", limit, err)
		}
		client.Of(c).Mu.Lock()
		admitted := m.cephfs != nil
		client.Of(c).Mu.Unlock()
		if admitted || len(client.Of(c).Calls) != 0 {
			t.Fatal("invalid fragment limit consumed session or request admission")
		}
	}
	pending := make(chan mdsSessionOpenResult, 1)
	go func() {
		s, _, err := m.ReconnectSession(ctx, lost, state, SessionOptions{RenewInterval: time.Hour})
		pending <- mdsSessionOpenResult{s, err}
	}()
	var total int
	for {
		sent := peer.next(t)
		if uint64(len(sent.Data))+41 > 1024 {
			t.Fatal("reconnect message exceeds the frame limit", len(sent.Data))
		}
		caps, realms, more, err := mdsproto.DecodeReconnect(sent, 0)
		if err != nil {
			t.Fatal(err)
		}
		total += len(caps)
		if more != (len(realms) == 0) {
			t.Fatal("realms must close the sequence", more, realms)
		}
		if !more {
			break
		}
	}
	if total != 6 {
		t.Fatal("split lost capabilities", total)
	}
	peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	got := <-pending
	if got.session != nil || !errors.Is(got.err, ErrSessionReconnectDenied) || !errors.Is(got.err, ErrSessionClosed) {
		t.Fatal("denied reconnect", got.err)
	}
	huge := ReconnectState{MaxMessageSize: 1024}
	huge.Caps = []cephmds.CapReconnect{{Ino: 1, Path: strings.Repeat("x", 2048)}}
	if _, _, err := m.ReconnectSession(ctx, lost, huge, SessionOptions{RenewInterval: time.Hour}); !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal("oversized capability admitted", err)
	}
}

// cephfsTestInode encodes a minimal REPLY_ENCODING InodeStat v8 for ino.
func cephfsTestInode(e *wire.Encoder, ino uint64) {
	b := wire.Encoder{}
	b.U64(ino)
	b.U64(mdsproto.NoSnap)
	b.U32(0)
	b.U64(1)
	b.U64(1)
	b.Raw(make([]byte, 33)) // reply cap
	b.Raw(make([]byte, 28)) // legacy layout
	b.Raw(make([]byte, 24)) // ctime, mtime, atime
	b.U32(0)
	b.Raw(make([]byte, 24)) // size, max size, truncate size
	b.U32(0)
	b.U32(0o40755)
	b.Raw(make([]byte, 12)) // uid, gid, nlink
	b.Raw(make([]byte, 40)) // dirstat and rstat counters
	b.Raw(make([]byte, 8))  // rctime
	b.U32(0)                // fragtree
	b.String("")
	b.Raw(make([]byte, 8)) // dir layout
	b.Bytes(nil)           // xattrs
	b.U64(0)
	b.Bytes(nil)
	quota := wire.Encoder{}
	quota.U64(0)
	quota.U64(0)
	b.Struct(1, 1, quota.Data)
	b.String("")
	b.Raw(make([]byte, 16)) // btime, change attr
	b.U32(^uint32(0))
	b.Raw(make([]byte, 16)) // snap btime, rsnaps
	b.U32(0)
	b.U8(0)
	b.Bytes(nil)
	b.Bytes(nil)
	opt := wire.Encoder{}
	opt.U32(0)
	b.Struct(1, 1, opt.Data)
	e.Struct(8, 1, b.Data)
}

func TestCephFSReconnectResubmitsChosenCallsFirst(t *testing.T) {
	t.Run("normal", func(t *testing.T) { checkReconnectCalls(t, false) })
	t.Run("cancel-during-open", func(t *testing.T) { checkReconnectCalls(t, true) })
}

func checkReconnectCalls(t *testing.T, raceOpen bool) {
	c, peers, ctx := cephfsTestClient(t)
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
	if err != nil {
		t.Fatal(err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
	opened := <-pending
	if opened.err != nil {
		t.Fatal(opened.err)
	}
	lost := opened.session
	mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	release := []cephmds.RequestRelease{{Ino: 1, CapID: 1, DentryName: "d"}}
	mkdir, _ := lost.Submit(ctx, Request{Op: cephmds.OpMkdir, Path: cephmds.FilePath{Ino: 1, Path: "d"}, Releases: release, Retry: 2})
	peer.next(t)
	getattr, _ := lost.Submit(ctx, Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 1}, FscryptAuth: []byte{7}})
	peer.next(t)
	lookup, _ := lost.Submit(ctx, Request{Op: cephmds.OpLookup, Path: cephmds.FilePath{Ino: 1, Path: "x"}})
	peer.next(t)
	trace := wire.Encoder{}
	cephfsTestInode(&trace, 0x10000000009)
	unsafe := cephfsReply(cephmds.OpMkdir, mkdir.Transaction(), 0, false, trace.Data)
	peer.send(t, unsafe)
	if first, err := mkdir.Wait(ctx); err != nil || first.Safe {
		t.Fatal(first, err)
	}
	peer.send(t, cephfsReply(cephmds.OpLookup, lookup.Transaction(), -2, true, nil))
	if _, err := lookup.WaitSafe(ctx); err != nil {
		t.Fatal(err)
	}
	_ = peer.conn.Close()
	<-lost.Done()
	<-peers // RESET resume attempt
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m2, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/0"})
	if err != nil {
		t.Fatal(err)
	}
	peer2 := mdsNextPeer(t, ctx, peers)
	if _, _, err := m2.ReconnectSession(ctx, lost, ReconnectState{Resubmit: []*RequestCall{lookup}}, SessionOptions{RenewInterval: time.Hour}); err == nil {
		t.Fatal("safe-replied call resubmitted")
	}
	if _, _, err := m2.ReconnectSession(ctx, lost, ReconnectState{Resubmit: []*RequestCall{getattr, getattr}}, SessionOptions{RenewInterval: time.Hour}); err == nil {
		t.Fatal("duplicate resubmission admitted")
	}
	type result struct {
		session *Session
		calls   []*RequestCall
		err     error
	}
	wait, cancel := cancelOpening(ctx)
	defer cancel()
	done := make(chan result, 1)
	go func() {
		s, calls, err := m2.ReconnectSession(wait, lost, ReconnectState{Resubmit: []*RequestCall{mkdir, getattr}, PendingCapFlushes: reconnectTestCapFlushes()}, SessionOptions{RenewInterval: time.Hour})
		done <- result{s, calls, err}
	}()
	replay, err := mdsproto.DecodeClientRequest(peer2.next(t), 0)
	if err != nil || replay.Flags&cephmds.RequestFlagReplay == 0 || replay.Ino != 0x10000000009 || replay.Retry != 3 || len(replay.Releases) != 0 || replay.Op != cephmds.OpMkdir {
		t.Fatal("replayed unsafe request", replay, err)
	}
	resend, err := mdsproto.DecodeClientRequest(peer2.next(t), 0)
	if err != nil || resend.Flags&cephmds.RequestFlagReplay != 0 || resend.Retry != 1 || resend.Op != cephmds.OpGetattr || !reflect.DeepEqual(resend.FscryptAuth, []byte{7}) {
		t.Fatal("resent unanswered request", resend, err)
	}
	for _, wanted := range reconnectTestCapFlushes() {
		frame := peer2.next(t)
		caps, err := mdsproto.DecodeCaps(frame, 0)
		if err != nil || frame.Transaction != wanted.FlushTID || !reflect.DeepEqual(caps, wanted.Caps) {
			t.Fatal("chosen cap flush must follow resubmissions in caller order", caps, err)
		}
	}
	if msg := peer2.next(t); msg.Type != ceph.ClientReconnectMessage {
		t.Fatal("reconnect must follow the resubmissions and chosen cap flushes", msg.Type)
	}
	if raceOpen {
		cancel()
		wait.answer(t, ctx, m2, peer2)
	} else {
		peer2.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
	}
	got := <-done
	if got.err != nil || got.session == nil || len(got.calls) != 2 || got.calls[0].Transaction() != mkdir.Transaction() || got.calls[1].Transaction() != getattr.Transaction() {
		t.Fatal("reconnect result", got.err, got.calls)
	}
	mdsSessionNext(t, peer2, cephmds.SessionRequestRenewCaps)
	peer2.send(t, cephfsReply(cephmds.OpMkdir, mkdir.Transaction(), 0, true, nil))
	peer2.send(t, cephfsReply(cephmds.OpGetattr, getattr.Transaction(), 0, true, nil))
	for _, call := range got.calls {
		if reply, err := call.WaitSafe(ctx); err != nil || !reply.Safe {
			t.Fatal("resubmitted call", reply, err)
		}
	}
	if len(client.Of(c).Calls) != 0 {
		t.Fatal("slots leaked", len(client.Of(c).Calls))
	}
}

func TestCephFSReconnectRejectsDuplicateInodesAcrossFragments(t *testing.T) {
	state := ReconnectState{MaxMessageSize: 1024, Caps: []cephmds.CapReconnect{{Ino: 1, CapID: 1, Path: strings.Repeat("a", 600)}, {Ino: 1, CapID: 2, Path: strings.Repeat("b", 600)}}}
	if _, err := reconnectMessages(state, 4096); !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal("duplicate inode across fragment boundary admitted", err)
	}
}

// The total state remains bounded even when every individual fragment would
// satisfy its codec count and byte limits.
func TestCephFSReconnectCollectionLimitsApplyAcrossFragments(t *testing.T) {
	t.Run("caps", func(t *testing.T) {
		state := ReconnectState{MaxMessageSize: 1024, Caps: make([]cephmds.CapReconnect, mdsproto.MaxReconnectCaps+1)}
		for i := range state.Caps {
			state.Caps[i].Ino = uint64(i + 1)
		}
		if messages, err := reconnectMessages(state, 4096); !errors.Is(err, messenger.ErrLimitExceeded) || len(messages) != 0 {
			t.Fatal("oversized total cap collection admitted", len(messages), err)
		}
	})
	t.Run("realms", func(t *testing.T) {
		state := ReconnectState{Realms: make([]cephmds.RealmReconnect, mdsproto.MaxReconnectRealms+1)}
		// The per-message encoder also rejects this count, wrapping wire.ErrLimit.
		// Require the earlier exchange-wide refusal.
		if messages, err := reconnectMessages(state, 4<<20); !errors.Is(err, messenger.ErrLimitExceeded) || !strings.Contains(err.Error(), "collection limits") || len(messages) != 0 {
			t.Fatal("expected exchange-wide realm refusal", len(messages), err)
		}
	})
}

// Stop the second SendControl at its admission select. The first fragment
// can reach the peer while later fragments are still pending.
type reconnectAdmissionBarrier struct {
	context.Context
	calls   atomic.Int32
	release chan struct{}
}

func (b *reconnectAdmissionBarrier) Done() <-chan struct{} {
	if b.calls.Add(1) == 2 {
		select {
		case <-b.release:
		case <-b.Context.Done():
		}
	}
	return b.Context.Done()
}

func TestReconnectDenialAfterFirstFragment(t *testing.T) {
	for _, op := range []uint32{cephmds.SessionClose, cephmds.SessionReject} {
		c, lost, peers, ctx := lostCephFSSession(t, 4096)
		m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/0"})
		if err != nil {
			t.Fatal(err)
		}
		peer := mdsNextPeer(t, ctx, peers)
		state := ReconnectState{MaxMessageSize: 1024}
		for i := range 6 {
			state.Caps = append(state.Caps, cephmds.CapReconnect{Ino: uint64(i + 1), CapID: uint64(i + 1), Path: strings.Repeat("p", 600)})
		}
		barrier := &reconnectAdmissionBarrier{Context: ctx, release: make(chan struct{})}
		result := make(chan error, 1)
		go func() {
			_, _, err := m.ReconnectSession(barrier, lost, state, SessionOptions{RenewInterval: time.Hour})
			result <- err
		}()
		if _, _, more, err := mdsproto.DecodeReconnect(peer.next(t), 0); err != nil || !more {
			t.Fatal("expected a partial reconnect", err)
		}
		client.Of(c).Mu.Lock()
		opening := m.cephfs
		client.Of(c).Mu.Unlock()
		peer.send(t, mdsSessionReply(op, 0))
		mdsAdmissionAwait(t, opening.done)
		close(barrier.release)
		err = <-result
		var unknown *messenger.OutcomeUnknownError
		var rejected *SessionRejectedError
		if errors.As(err, &unknown) || op == cephmds.SessionClose && !errors.Is(err, ErrSessionReconnectDenied) || op == cephmds.SessionReject && !errors.As(err, &rejected) {
			t.Fatalf("confirmed reconnect refusal %d: %v", op, err)
		}
	}
}
