package mds

import (
	"context"
	"encoding/hex"
	"errors"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestMDSSessionOpenRenewCloseWire(t *testing.T) {
	c, m, peer, ctx, _ := mdsTestOpen(t)
	peer.sessions.Store(true)
	if _, err := m.OpenSession(ctx, SessionOptions{}); err == nil || err.Error() != "ceph: MDS session requires a positive RenewInterval" {
		t.Fatal("zero RenewInterval admitted")
	}
	if _, err := m.OpenSession(ctx, SessionOptions{RenewInterval: time.Hour, MaxEvents: 4097}); err == nil || err.Error() != "ceph: MDS session MaxEvents must be between 1 and 4096" {
		t.Fatal("oversized event bound admitted")
	}
	metadata := map[string]string{"root": "/", "entity_id": "test"}
	pending := mdsStartSession(m, ctx, SessionOptions{Metadata: metadata, RenewInterval: time.Hour})
	request := peer.next(t)
	want := mdsproto.EncodeRequestOpen(metadata, mdsproto.ClientFeatures)
	if request.Version != 7 || request.CompatVersion != 1 || hex.EncodeToString(request.Front) != hex.EncodeToString(want.Front) || len(request.Data) != 0 {
		t.Fatal("REQUEST_OPEN wire differs", request.Version, hex.EncodeToString(request.Front))
	}
	metadata["root"] = "/changed"
	if _, err := m.OpenSession(ctx, SessionOptions{RenewInterval: time.Hour}); !errors.Is(err, ErrSessionExists) {
		t.Fatal("second session on one connection", err)
	}
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, map[string]string{}, 0, true))
	got := awaitSessionOpen(t, ctx, pending)
	if got.err != nil {
		t.Fatal(got.err)
	}
	s := got.session
	status := s.Status()
	if status.State != SessionOpen || status.Generation != 1 || status.GlobalID != 42 || status.Target != m.target || !FeatureBitsetHas(status.Open.SupportedFeatures, 23) || status.Open.Metadata == nil {
		t.Fatal("open status", status)
	}
	if !reflect.DeepEqual(status.Open.CapAuths, []cephmds.CapAuth{{UID: -1, GIDs: []uint32{1000}, FilesystemName: "cephfs", Readable: true, Writeable: true}}) {
		t.Fatal("cap auths", status.Open.CapAuths)
	}
	status.Open.CapAuths[0].GIDs[0] = 7
	if s.Status().Open.CapAuths[0].GIDs[0] != 1000 {
		t.Fatal("status aliases session state")
	}
	first := mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	if first.Sequence != 1 {
		t.Fatal("first renewal", first)
	}
	renewed := make(chan error, 1)
	go func() {
		r, err := s.Renew(ctx)
		if err == nil && (r.Sequence < 2 || r.Requested.IsZero() || r.Confirmed.Before(r.Requested)) {
			err = errors.New("renewal receipt")
		}
		renewed <- err
	}()
	second := mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	if second.Sequence != 2 {
		t.Fatal("explicit renewal", second)
	}
	// A later reply covers the older outstanding renewal.
	peer.send(t, mdsSessionReply(cephmds.SessionRenewCaps, 2))
	if err := clienttest.Receive(t, renewed); err != nil {
		t.Fatal(err)
	}
	if r := s.Status().LastRenewal; r.Sequence != 2 || s.Status().RenewSequence != 2 {
		t.Fatal("renewal status", r)
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close(ctx) }()
	closeRequest := mdsSessionNext(t, peer, cephmds.SessionRequestClose)
	if closeRequest.Sequence != 0 || closeRequest.Version != 1 {
		t.Fatal("REQUEST_CLOSE", closeRequest)
	}
	mdsWaitState(t, s, SessionClosing)
	peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	if err := clienttest.Receive(t, closed); err != nil {
		t.Fatal(err)
	}
	if s.Status().State != SessionClosed || !errors.Is(s.Err(), ErrSessionClosed) {
		t.Fatal("confirmed close", s.Status())
	}
	select {
	case <-s.Done():
	default:
		t.Fatal("closed session not done")
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal("repeated close", err)
	}
	// The command transport survives a confirmed CephFS close, and the slot is
	// released for an explicit new session generation.
	command := mdsStartCommand(m, ctx)
	peer.reply(t, peer.next(t), 0, "ok", nil)
	if outcome := mdsAwaitOutcome(t, ctx, command); outcome.err != nil {
		t.Fatal(outcome.err)
	}
	next := mdsOpenTestSession(t, ctx, m, peer, time.Hour)
	if next.Status().Generation != 2 {
		t.Fatal("session generation", next.Status().Generation)
	}
	_ = c
}

func TestMDSSessionRejectAndServerClose(t *testing.T) {
	_, m, peer, ctx, _ := mdsTestOpen(t)
	peer.sessions.Store(true)
	pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	peer.send(t, mdsSessionV7(cephmds.SessionReject, 0, map[string]string{"error_string": "blocklisted (blacklisted)"}, cephmds.SessionFlagBlocklisted, false))
	got := awaitSessionOpen(t, ctx, pending)
	var rejected *SessionRejectedError
	if got.session != nil || !errors.As(got.err, &rejected) || rejected.Reason != "blocklisted (blacklisted)" || !rejected.Blocklisted || rejected.Flags != 1 {
		t.Fatal("reject", got.err)
	}
	pending = mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	peer.send(t, mdsSessionReply(cephmds.SessionReject, 0))
	got = awaitSessionOpen(t, ctx, pending)
	if !errors.As(got.err, &rejected) || rejected.Reason != "" || rejected.Blocklisted {
		t.Fatal("head-only reject", got.err)
	}
	pending = mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	if got = awaitSessionOpen(t, ctx, pending); got.session != nil || !errors.Is(got.err, ErrSessionClosed) {
		t.Fatal("close before open", got.err)
	}
	// Confirmed refusals leave no unresolved state; the connection stays usable.
	mdsOpenTestSession(t, ctx, m, peer, time.Hour)
}

func TestMDSSessionCanceledOpenKeepsUncertainHandle(t *testing.T) {
	_, m, peer, ctx, _ := mdsTestOpen(t)
	peer.sessions.Store(true)
	short, cancel := context.WithCancel(ctx)
	pending := mdsStartSession(m, short, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	cancel()
	got := awaitSessionOpen(t, ctx, pending)
	var unknown *messenger.OutcomeUnknownError
	if got.session == nil || !errors.As(got.err, &unknown) || !errors.Is(got.err, context.Canceled) || got.session.Status().State != SessionOpening {
		t.Fatal("canceled open must return the opening handle", got)
	}
	if _, err := m.OpenSession(ctx, SessionOptions{RenewInterval: time.Hour}); !errors.Is(err, ErrSessionExists) {
		t.Fatal(err)
	}
	if _, err := got.session.Renew(ctx); !errors.Is(err, ErrSessionNotOpen) {
		t.Fatal("renewal before OPEN", err)
	}
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
	if _, err := got.session.WaitOpen(ctx); err != nil {
		t.Fatal(err)
	}
	mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	closed := make(chan error, 1)
	go func() { closed <- got.session.Close(ctx) }()
	mdsSessionNext(t, peer, cephmds.SessionRequestClose)
	peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	if err := clienttest.Receive(t, closed); err != nil {
		t.Fatal(err)
	}
}

func TestMDSSessionEventsStaleAndFlushAck(t *testing.T) {
	_, m, peer, ctx, _ := mdsTestOpen(t)
	s := mdsOpenTestSession(t, ctx, m, peer, time.Hour)
	peer.send(t, mdsSessionReply(cephmds.SessionStale, 0))
	event, err := s.Next(ctx)
	if err != nil || event.Op != cephmds.SessionStale || event.Received.IsZero() {
		t.Fatal("stale event", event, err)
	}
	mdsWaitState(t, s, SessionStale)
	renew := mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	if renew.Sequence != 2 {
		t.Fatal("STALE did not trigger an immediate renewal", renew)
	}
	peer.send(t, mdsSessionReply(cephmds.SessionRenewCaps, 2))
	mdsWaitState(t, s, SessionOpen)
	recall := mdsSessionReply(cephmds.SessionRecallState, 0)
	head := mdsSessionHead(cephmds.SessionRecallState, 0)
	head.Data = head.Data[:20]
	head.U32(100)
	head.U32(7)
	recall.Front = head.Data
	peer.send(t, recall)
	peer.send(t, mdsSessionReply(cephmds.SessionFlushMessage, 9))
	peer.send(t, mdsSessionReply(cephmds.SessionForceReadOnly, 0))
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 3, nil, 0, false))
	for _, want := range []SessionEvent{{Op: cephmds.SessionRecallState, MaxCaps: 100, MaxLeases: 7}, {Op: cephmds.SessionFlushMessage, Sequence: 9}, {Op: cephmds.SessionForceReadOnly}, {Op: cephmds.SessionOpen, Sequence: 3}} {
		event, err := s.Next(ctx)
		if err != nil || event.Op != want.Op || event.Sequence != want.Sequence || event.MaxCaps != want.MaxCaps || event.MaxLeases != want.MaxLeases {
			t.Fatal("event", event, err, want)
		}
	}
	if !s.Status().ReadOnly || s.Status().PushSequence != 3 {
		t.Fatal("read-only or push sequence status", s.Status())
	}
	if err := s.AcknowledgeFlush(ctx, 9); err != nil {
		t.Fatal(err)
	}
	if ack := mdsSessionNext(t, peer, cephmds.SessionFlushMessageAck); ack.Sequence != 9 {
		t.Fatal("flush ack", ack)
	}
	// REQUEST_CLOSE carries the adopted OPEN push sequence.
	closed := make(chan error, 1)
	go func() { closed <- s.Close(ctx) }()
	if request := mdsSessionNext(t, peer, cephmds.SessionRequestClose); request.Sequence != 3 {
		t.Fatal("close push sequence", request)
	}
	peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	if err := clienttest.Receive(t, closed); err != nil {
		t.Fatal(err)
	}
}

func TestMDSSessionPeriodicRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, m, peer, ctx, _ := mdsTestOpen(t)
		s := mdsOpenTestSession(t, ctx, m, peer, 20*time.Millisecond)
		for want := uint64(2); want <= 4; want++ {
			renew := mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
			if renew.Sequence != want {
				t.Fatal("periodic renewal sequence", renew.Sequence, want)
			}
			peer.send(t, mdsSessionReply(cephmds.SessionRenewCaps, want))
			synctest.Wait()
			if got := s.Status().LastRenewal.Sequence; got != want {
				t.Fatal("renewal acknowledgement", got, want)
			}
		}
	})
}

func TestMDSSessionProtocolViolationsAndOverflowAreTerminal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		push   message.Message
		want   error
		detail string
	}{
		{"recall before open", mdsSessionReply(cephmds.SessionRecallState, 0), message.ErrFrame, "session control before OPEN"},
		{"flush before open", mdsSessionReply(cephmds.SessionFlushMessage, 0), message.ErrFrame, "session control before OPEN"},
		{"renew before open", mdsSessionReply(cephmds.SessionRenewCaps, 1), message.ErrFrame, "RENEWCAPS before OPEN"},
		{"stale before open", mdsSessionReply(cephmds.SessionStale, 0), message.ErrFrame, "STALE before OPEN"},
		{"client operation", mdsSessionReply(cephmds.SessionRequestOpen, 0), message.ErrFrame, "unexpected MDS session operation"},
		{"unknown operation", mdsSessionReply(99, 0), message.ErrFrame, "unexpected MDS session operation"},
		{"malformed", message.Message{Type: ceph.ClientSessionMessage, Version: 3, CompatVersion: 1, Front: mdsSessionHead(cephmds.SessionOpen, 0).Data}, message.ErrFrame, "invalid MDS session message"},
		{"capability", message.Message{Type: ceph.ClientCapsMessage, Version: 1, CompatVersion: 1}, ceph.ErrFeatures, "unsupported MDS message"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, m, peer, ctx, _ := mdsTestOpen(t)
			peer.sessions.Store(true)
			pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
			mdsSessionNext(t, peer, cephmds.SessionRequestOpen)
			peer.send(t, tc.push)
			got := awaitSessionOpen(t, ctx, pending)
			if got.session != nil || !errors.Is(got.err, tc.want) || !strings.Contains(got.err.Error(), tc.detail) {
				t.Fatal("protocol violation", got.err)
			}
			select {
			case <-m.Done():
			case <-ctx.Done():
				t.Fatal("protocol violation left the MDS connection open", ctx.Err())
			}
			if _, err := Open(ctx, m.client.owner, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"}); !errors.Is(err, ErrSessionActive) {
				t.Fatal("queued REQUEST_OPEN must leave the address unresolved", err)
			}
		})
	}
	_, m, peer, ctx, _ := mdsTestOpen(t)
	peer.sessions.Store(true)
	pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour, MaxEvents: 1})
	peer.next(t)
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
	opened := awaitSessionOpen(t, ctx, pending)
	if opened.err != nil {
		t.Fatal(opened.err)
	}
	s := opened.session
	peer.send(t, mdsSessionReply(cephmds.SessionRecallState, 0))
	peer.send(t, mdsSessionReply(cephmds.SessionRecallState, 0))
	select {
	case <-s.Done():
	case <-ctx.Done():
		t.Fatal("event overflow left the MDS session open", ctx.Err())
	}
	if s.Status().State != SessionLost || !errors.Is(m.session.Err(), ErrSessionOverflow) {
		t.Fatal("overflow must fail the connection", s.Status(), m.session.Err())
	}
	// The accepted event is still delivered before the terminal cause.
	if event, err := s.Next(ctx); err != nil || event.Op != cephmds.SessionRecallState {
		t.Fatal("accepted event lost", event, err)
	}
	if _, err := s.Next(ctx); !errors.Is(err, ErrSessionOverflow) {
		t.Fatal("terminal cause", err)
	}
	if err := s.Close(ctx); !errors.Is(err, ErrSessionActive) {
		t.Fatal("close after loss must report the unconfirmed remote session", err)
	}
}

func TestMDSSessionAddressGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := controltest.Options(t, 20, [16]byte{1})
	options.EnableMDS, options.MaxMDSConnections = true, 4
	peers := make(chan *mdsTestPeer, 16)
	var dials atomic.Uint32
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		clientPipe, server := net.Pipe()
		client := &mdsTestClientConn{Conn: clientPipe}
		if endpoint == "192.0.2.1:6805" {
			dials.Add(1)
			peer := &mdsTestPeer{conn: server, client: client, requests: make(chan message.Message, 64), done: make(chan struct{}), errors: make(chan error, 1)}
			select {
			case peers <- peer:
			case <-ctx.Done():
				cleanuptest.Close(client)
				cleanuptest.Close(server)
				return nil, ctx.Err()
			}
			go peer.serve()
		} else {
			peertest.Run(t, server, func() error { return mdsMockMonitor(server) })
		}
		return client, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	address := "v2:192.0.2.1:6805/17"
	commandOnly, err := Open(ctx, c, Target{FilesystemID: 1, Rank: 0, Address: address})
	if err != nil {
		t.Fatal(err)
	}
	mdsNextPeer(t, ctx, peers)
	// Every MDS connection presents the client's one address, which the MDS
	// registers stateful connections by: a second handle at the address
	// would replace the first connection.
	if _, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: address}); !errors.Is(err, ErrAddressInUse) {
		t.Fatal("second connection at one MDS address", err)
	}
	if err := commandOnly.Close(); err != nil {
		t.Fatal(err)
	}
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: address})
	if err != nil {
		t.Fatal(err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	s := mdsOpenTestSession(t, ctx, m, peer, time.Hour)
	if _, err := Open(ctx, c, Target{FilesystemID: 8, Rank: 0, Address: address}); !errors.Is(err, ErrSessionActive) {
		t.Fatal("a new connection would take over the remote session", err)
	}
	if _, err := Open(ctx, c, Target{FilesystemID: 8, Rank: 0, Address: "v2:192.0.2.1:6805/0"}); err != nil {
		t.Fatal("other MDS address blocked", err)
	}
	mdsNextPeer(t, ctx, peers)
	// Closing the connection under an open session leaves it unresolved.
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.Done():
	case <-ctx.Done():
		t.Fatal("session still active after connection close", ctx.Err())
	}
	if s.Status().State != SessionLost {
		t.Fatal("connection close did not lose the session", s.Status())
	}
	if _, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: address}); !errors.Is(err, ErrSessionActive) {
		t.Fatal("unresolved address reopened", err)
	}
	if dials.Load() != 3 {
		t.Fatal("unexpected dials", dials.Load())
	}
}

func TestMDSOpenLossAfterRequestFencesAddress(t *testing.T) {
	c, m, peer, ctx, _ := mdsTestOpen(t)
	peer.sessions.Store(true)
	pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	_ = peer.conn.Close()
	got := awaitSessionOpen(t, ctx, pending)
	var unknown *messenger.OutcomeUnknownError
	if got.session != nil || !errors.As(got.err, &unknown) || !errors.Is(got.err, m.session.Err()) {
		t.Fatal("queued OPEN lost its transport cause or uncertainty", got.err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, c, m.target); !errors.Is(err, ErrSessionActive) {
		t.Fatal("unconfirmed OPEN did not fence the address", err)
	}
}

func TestWaitOpenDuringCloseBeforeAdmission(t *testing.T) {
	t.Run("CLOSE without OPEN", func(t *testing.T) { waitOpenDuringClose(t, false) })
	t.Run("OPEN before CLOSE", func(t *testing.T) { waitOpenDuringClose(t, true) })
}

func waitOpenDuringClose(t *testing.T, admit bool) {
	_, m, peer, ctx, _ := mdsTestOpen(t)
	peer.sessions.Store(true)
	short, cancel := context.WithCancel(ctx)
	pending := mdsStartSession(m, short, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	cancel()
	got := awaitSessionOpen(t, ctx, pending)
	if got.session == nil || got.session.Status().State != SessionOpening {
		t.Fatal(got.err)
	}
	s := got.session
	closed := make(chan error, 1)
	go func() { closed <- s.Close(ctx) }()
	mdsSessionNext(t, peer, cephmds.SessionRequestClose)
	mdsWaitState(t, s, SessionClosing)
	if _, err := s.WaitOpen(short); !errors.Is(err, context.Canceled) {
		t.Fatal("unconfirmed OPEN", err)
	}
	if admit {
		peer.send(t, mdsSessionV7(cephmds.SessionOpen, 7, map[string]string{"key": "original"}, 0, true))
		event, err := s.Next(ctx)
		if err != nil || event.Op != cephmds.SessionOpen || event.Metadata["key"] != "original" || len(event.SupportedFeatures) == 0 {
			t.Fatal(event, err)
		}
		// Next has consumed the OPEN. WaitOpen must have an independent copy
		// immediately, even when its caller has no time left to wait.
		event.Metadata["key"] = "changed"
		event.SupportedFeatures[0] = 0
		info, err := s.WaitOpen(short)
		if err != nil || info.Sequence != 7 || info.Metadata["key"] != "original" || len(info.CapAuths) != 1 || len(info.SupportedFeatures) == 0 || info.SupportedFeatures[0] != 0xff {
			t.Fatal(info, err)
		}
		if status := s.Status(); status.State != SessionClosing || status.RenewSequence != 0 {
			t.Fatal(status)
		}
		peer.send(t, mdsSessionReply(cephmds.SessionClose, 7))
	} else {
		wait := make(chan error, 1)
		go func() { _, err := s.WaitOpen(ctx); wait <- err }()
		peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
		if err := clienttest.Receive(t, wait); !errors.Is(err, ErrSessionClosed) {
			t.Fatal(err)
		}
	}
	if err := clienttest.Receive(t, closed); err != nil {
		t.Fatal(err)
	}
}

func TestSessionControlLimits(t *testing.T) {
	_, m, p, ctx, _ := mdsTestOpen(t)
	if _, err := m.OpenSession(ctx, SessionOptions{RenewInterval: time.Hour, EnableMetrics: true}); !errors.Is(err, ErrCephFSDisabled) {
		t.Fatal("metrics", err)
	}
	many := map[string]string{}
	for i := 0; i <= int(mdsproto.MaxSessionMetadata); i++ {
		many[strconv.Itoa(i)] = ""
	}
	for _, metadata := range []map[string]string{many, {"key": strings.Repeat("x", int(m.client.options.MaxFrameSize))}} {
		if _, err := m.OpenSession(ctx, SessionOptions{RenewInterval: time.Hour, Metadata: metadata}); !errors.Is(err, messenger.ErrLimitExceeded) {
			t.Fatal("metadata", err)
		}
	}
	p.sessions.Store(true)
	pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	mdsSessionNext(t, p, cephmds.SessionRequestOpen)
	profile := clienttest.Profile(20)
	profile.CephFS &^= 1 << ceph.CephFSFeatureLuminous
	p.send(t, sessionMessage(cephmds.SessionOpen, 0, nil, 0, false, profile))
	got := awaitSessionOpen(t, ctx, pending)
	if got.err != nil {
		t.Fatal(got.err)
	}
	s := got.session
	mdsSessionNext(t, p, cephmds.SessionRequestRenewCaps)
	if err := s.FlushJournal(ctx); !errors.Is(err, ErrRequestFeatures) {
		t.Fatal("journal without luminous", err)
	}
	for seq := uint64(2); seq <= 65; seq++ {
		if _, err := s.sendRenewal(ctx); err != nil {
			t.Fatal(err)
		}
		if mdsSessionNext(t, p, cephmds.SessionRequestRenewCaps).Sequence != seq {
			t.Fatal(seq)
		}
	}
	s.mu.Lock()
	_, first := s.renewSent[1]
	_, second := s.renewSent[2]
	n := len(s.renewSent)
	s.mu.Unlock()
	if first || !second || n != 64 {
		t.Fatal("outstanding renewals", first, second, n)
	}
	p.send(t, mdsSessionReply(cephmds.SessionRenewCaps, 66))
	select {
	case <-s.Done():
		if !errors.Is(s.Err(), message.ErrFrame) || !strings.Contains(s.Err().Error(), "unsent sequence") {
			t.Fatal(s.Err())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestCephFSDispatchBeforeOpen(t *testing.T) {
	_, m, _, _ := reconnectSlotFixture(t, 0, 0)
	m.target.Rank = 1
	if _, err := m.OpenSession(t.Context(), SessionOptions{EnableMetrics: true, RenewInterval: time.Hour}); err == nil || !strings.Contains(err.Error(), "rank zero") {
		t.Fatal(err)
	}
	if err := m.dispatchMDSMessage(snapSplit()); !errors.Is(err, message.ErrFrame) || !strings.Contains(err.Error(), "without a local session") {
		t.Fatal(err)
	}
	m.cephfs = &Session{conn: m, state: SessionOpening}
	if err := m.dispatchMDSMessage(snapSplit()); !errors.Is(err, message.ErrFrame) || !strings.Contains(err.Error(), "outside an open session") {
		t.Fatal(err)
	}
}

func TestSessionControlRefusalsBeforeSend(t *testing.T) {
	_, m, _, _ := reconnectSlotFixture(t, 0, 0)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	options := SessionOptions{RenewInterval: time.Hour}
	if s, err := m.OpenSession(ctx, options); s != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled open", err)
	}
	s := &Session{conn: m, state: SessionOpening}
	if renewal, err := s.Renew(ctx); !errors.Is(err, context.Canceled) || renewal.Sequence != 0 {
		t.Fatal("canceled renewal", renewal, err)
	}
	if err := s.AcknowledgeFlush(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled flush acknowledgement", err)
	}
	if err := s.FlushJournal(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled flush", err)
	}
	if err := s.FlushJournal(t.Context()); !errors.Is(err, ErrSessionNotOpen) {
		t.Fatal("flush before open", err)
	}
	if err := s.AcknowledgeFlush(t.Context(), 1); !errors.Is(err, ErrSessionNotOpen) {
		t.Fatal("acknowledgement before open", err)
	}
	s.state = SessionOpen
	s.renewSeq = ^uint64(0)
	s.renewSent = make(map[uint64]time.Time)
	if renewal, err := s.Renew(t.Context()); err == nil || err.Error() != "ceph: MDS session renewal sequences exhausted" || renewal.Sequence != 0 || s.renewSeq != ^uint64(0) || len(s.renewSent) != 0 {
		t.Fatal("renewal sequence wrapped", renewal, err, s.renewSeq, s.renewSent)
	}
	s.state = SessionLost
	s.err = errors.New("session lost")
	if err := s.FlushJournal(t.Context()); !errors.Is(err, s.err) {
		t.Fatal("flush after loss", err)
	}
	c := m.client.mdsConns()
	c.unresolved = map[ceph.Address]bool{m.address: true}
	bound, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if got, err := m.OpenSession(bound, options); got != nil || !errors.Is(err, ErrSessionActive) {
		t.Fatal("unresolved address", err)
	}
	delete(c.unresolved, m.address)
	c.sessionGeneration = ^uint64(0)
	if got, err := m.OpenSession(bound, options); got != nil || err == nil || err.Error() != "ceph: MDS session generations exhausted" {
		t.Fatal("exhausted generation", err)
	}
	if m.cephfs != nil || c.sessionGeneration != ^uint64(0) {
		t.Fatal("refusal installed a session or wrapped its generation")
	}
}

func TestSnapPushSequenceCannotWrap(t *testing.T) {
	_, m, _, _ := reconnectSlotFixture(t, 0, 0)
	s := &Session{conn: m, state: SessionOpen, push: ^uint64(0)}
	m.cephfs = s
	if err := m.dispatchMDSMessage(snapSplit()); !errors.Is(err, message.ErrFrame) || !strings.Contains(err.Error(), "push sequence exhausted") || s.push != ^uint64(0) {
		t.Fatal("snap push", s.push, err)
	}
}
