package mds

import (
	"context"
	"encoding/binary"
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

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic MDS session peers check local protocol and lifetime policy. They
// are not native interoperability evidence.

func mdsSessionHead(op uint32, seq uint64) *wire.Encoder {
	e := &wire.Encoder{}
	e.U32(op)
	e.U64(seq)
	e.U64(0)
	e.U32(0)
	e.U32(0)
	return e
}

func mdsSessionReply(op uint32, seq uint64) message.Message {
	return message.Message{Type: ceph.ClientSessionMessage, Version: 1, CompatVersion: 1, Front: mdsSessionHead(op, seq).Data}
}

func mdsSessionV7(op uint32, seq uint64, metadata map[string]string, flags uint32, capAuths bool) message.Message {
	return sessionMessage(op, seq, metadata, flags, capAuths, clienttest.Profile(20))
}
func sessionMessage(op uint32, seq uint64, metadata map[string]string, flags uint32, capAuths bool, p clienttest.Release) message.Message {
	e := mdsSessionHead(op, seq)
	e.U32(uint32(len(metadata)))
	for k, v := range metadata {
		e.String(k)
		e.String(v)
	}
	features := []byte{}
	if op == cephmds.SessionOpen {
		features = binary.LittleEndian.AppendUint64(nil, p.CephFS)
	}
	e.Bytes(features)
	metric := wire.Encoder{}
	metric.Bytes(nil)
	e.Struct(1, 1, metric.Data)
	e.U32(flags)
	if p.Session >= 6 {
		if capAuths {
			e.U32(1)
			match := wire.Encoder{}
			match.U64(^uint64(0))
			match.U32(1)
			match.U32(1000)
			match.String("")
			match.String("cephfs")
			match.U8(0)
			auth := wire.Encoder{}
			auth.Struct(1, 1, match.Data)
			auth.U8(1)
			auth.U8(1)
			e.Struct(1, 1, auth.Data)
		} else {
			e.U32(0)
		}
	}
	if p.Session >= 7 {
		e.U64(^uint64(0))
	}
	return message.Message{Type: ceph.ClientSessionMessage, Version: p.Session, CompatVersion: 1, Front: e.Data}
}

func mdsSessionNext(t *testing.T, peer *mdsTestPeer, op uint32) cephmds.ClientSession {
	t.Helper()
	m := peer.next(t)
	if m.Type != ceph.ClientSessionMessage || m.Priority != 127 || m.CompatVersion != 1 || m.Transaction != 0 {
		t.Fatal("unexpected client session envelope", m.Type, m.Priority, m.CompatVersion, m.Transaction)
	}
	// Decode the client's request with the shared head layout.
	d := wire.NewDecoder(m.Front)
	got := cephmds.ClientSession{Version: m.Version, Op: d.U32(), Sequence: d.U64()}
	if got.Op != op {
		t.Fatalf("client session op = %d, want %d", got.Op, op)
	}
	return got
}

type mdsSessionOpenResult struct {
	session *Session
	err     error
}

func mdsStartSession(m *Connection, ctx context.Context, options SessionOptions) <-chan mdsSessionOpenResult {
	done := make(chan mdsSessionOpenResult, 1)
	go func() {
		s, err := m.OpenSession(ctx, options)
		done <- mdsSessionOpenResult{s, err}
	}()
	return done
}

func mdsOpenTestSession(t *testing.T, ctx context.Context, m *Connection, peer *mdsTestPeer, interval time.Duration) *Session {
	t.Helper()
	peer.sessions.Store(true)
	pending := mdsStartSession(m, ctx, SessionOptions{Metadata: map[string]string{"entity_id": "test"}, RenewInterval: interval})
	request := peer.next(t)
	if request.Type != ceph.ClientSessionMessage || request.Version != 7 {
		t.Fatal("REQUEST_OPEN envelope", request.Type, request.Version)
	}
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, map[string]string{}, 0, true))
	got := <-pending
	if got.err != nil {
		t.Fatal(got.err)
	}
	renew := mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	if renew.Sequence != 1 || renew.Version != 1 {
		t.Fatal("OPEN did not trigger the immediate first renewal", renew)
	}
	peer.send(t, mdsSessionReply(cephmds.SessionRenewCaps, 1))
	return got.session
}

func mdsWaitState(t *testing.T, s *Session, state SessionState) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for s.Status().State != state {
		if time.Now().After(deadline) {
			t.Fatalf("session state = %d, want %d", s.Status().State, state)
		}
		time.Sleep(time.Millisecond)
	}
}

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
	got := <-pending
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
	if err := <-renewed; err != nil {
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
	if err := <-closed; err != nil {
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
	peer.send(t, mdsSessionV7(mdsproto.SessionReject, 0, map[string]string{"error_string": "blocklisted (blacklisted)"}, mdsproto.SessionFlagBlocklisted, false))
	got := <-pending
	var rejected *SessionRejectedError
	if got.session != nil || !errors.As(got.err, &rejected) || rejected.Reason != "blocklisted (blacklisted)" || !rejected.Blocklisted || rejected.Flags != 1 {
		t.Fatal("reject", got.err)
	}
	pending = mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	peer.send(t, mdsSessionReply(mdsproto.SessionReject, 0))
	got = <-pending
	if !errors.As(got.err, &rejected) || rejected.Reason != "" || rejected.Blocklisted {
		t.Fatal("head-only reject", got.err)
	}
	pending = mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	if got = <-pending; got.session != nil || !errors.Is(got.err, ErrSessionClosed) {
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
	got := <-pending
	var unknown *messenger.OutcomeUnknownError
	if got.session == nil || !errors.As(got.err, &unknown) || !errors.Is(got.err, context.Canceled) || got.session.Status().State != SessionOpening {
		t.Fatal("canceled open must return the opening handle", got)
	}
	if _, err := m.OpenSession(ctx, SessionOptions{RenewInterval: time.Hour}); !errors.Is(err, ErrSessionExists) {
		t.Fatal(err)
	}
	if _, err := got.session.Renew(ctx); err == nil {
		t.Fatal("renewal before OPEN")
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
	if err := <-closed; err != nil {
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
	if ack := mdsSessionNext(t, peer, mdsproto.SessionFlushMessageAck); ack.Sequence != 9 {
		t.Fatal("flush ack", ack)
	}
	// REQUEST_CLOSE carries the adopted OPEN push sequence.
	closed := make(chan error, 1)
	go func() { closed <- s.Close(ctx) }()
	if request := mdsSessionNext(t, peer, cephmds.SessionRequestClose); request.Sequence != 3 {
		t.Fatal("close push sequence", request)
	}
	peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	if err := <-closed; err != nil {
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
	for name, send := range map[string][]message.Message{
		"recall before open": {mdsSessionReply(cephmds.SessionRecallState, 0)},
		"flush before open":  {mdsSessionReply(cephmds.SessionFlushMessage, 0)},
		"renew before open":  {mdsSessionReply(cephmds.SessionRenewCaps, 1)},
		"stale before open":  {mdsSessionReply(cephmds.SessionStale, 0)},
		"client operation":   {mdsSessionReply(cephmds.SessionRequestOpen, 0)},
		"unknown operation":  {mdsSessionReply(99, 0)},
		"malformed":          {{Type: ceph.ClientSessionMessage, Version: 3, CompatVersion: 1, Front: mdsSessionHead(cephmds.SessionOpen, 0).Data}},
		"capability":         {{Type: ceph.ClientCapsMessage, Version: 1, CompatVersion: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			_, m, peer, ctx, _ := mdsTestOpen(t)
			peer.sessions.Store(true)
			pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
			peer.next(t)
			for _, message := range send {
				peer.send(t, message)
			}
			got := <-pending
			want := message.ErrFrame
			if name == "capability" {
				want = ceph.ErrFeatures
			}
			if got.session != nil || !errors.Is(got.err, want) {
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
	s := (<-pending).session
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
			peers <- peer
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
	<-peers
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
	peer := <-peers
	s := mdsOpenTestSession(t, ctx, m, peer, time.Hour)
	if _, err := Open(ctx, c, Target{FilesystemID: 8, Rank: 0, Address: address}); !errors.Is(err, ErrSessionActive) {
		t.Fatal("a new connection would take over the remote session", err)
	}
	if _, err := Open(ctx, c, Target{FilesystemID: 8, Rank: 0, Address: "v2:192.0.2.1:6805/0"}); err != nil {
		t.Fatal("other MDS address blocked", err)
	}
	<-peers
	// Closing the connection under an open session leaves it unresolved.
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	<-s.Done()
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
	got := <-pending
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
	got := <-pending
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
		if err != nil || info.Sequence != 7 || info.Metadata["key"] != "original" || len(info.CapAuths) != 1 || len(info.SupportedFeatures) == 0 || info.SupportedFeatures[0] != 0xe0 {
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
		if err := <-wait; !errors.Is(err, ErrSessionClosed) {
			t.Fatal(err)
		}
	}
	if err := <-closed; err != nil {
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
	got := <-pending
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
