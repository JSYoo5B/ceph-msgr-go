package mds

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic CephFS peers check request correlation, push ordering and
// lifetime policy with the Go codecs. They are not native interoperability.

var allMDSCephFSFeatures = binary.LittleEndian.AppendUint64(nil, clienttest.Profile(20).CephFS)

// resetResume answers every SESSION_RECONNECT with a full SESSION_RESET.
func resetResume(transport.Frame) (transport.Tag, []byte) { return transport.SessionReset, []byte{1} }

func cephfsTestClient(t *testing.T) (*control.Client, <-chan *mdsTestPeer, context.Context) {
	t.Helper()
	return cephfsTestClientWith(t, func(peer *mdsTestPeer, dial int) {
		if dial > 1 {
			peer.reconnect = resetResume
		}
	})
}

// cephfsTestClientWith lets a test configure each dialed MDS peer (dial
// counts from 1); later dials are Messenger resume attempts.
func cephfsTestClientWith(t *testing.T, configure func(*mdsTestPeer, int)) (*control.Client, <-chan *mdsTestPeer, context.Context) {
	t.Helper()
	return cephfsTestClientOptions(t, configure, nil)
}

// cephfsTestClientOptions also lets a test change the client options.
func cephfsTestClientOptions(t *testing.T, configure func(*mdsTestPeer, int), change func(*control.Options)) (*control.Client, <-chan *mdsTestPeer, context.Context) {
	t.Helper()
	return cephfsCluster(t, 20, configure, change)
}
func cephfsCluster(t *testing.T, mon byte, configure func(*mdsTestPeer, int), change func(*control.Options)) (*control.Client, <-chan *mdsTestPeer, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	options := controltest.Options(t, mon, [16]byte{1})
	key, credential := clienttest.AESCredential(t)
	options.Key = key
	options.EnableMDS, options.EnableCephFS, options.MaxMDSConnections, options.MaxInFlight = true, true, 2, 4
	if change != nil {
		change(&options)
	}
	peers := make(chan *mdsTestPeer, 16)
	var dials atomic.Int32
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		clientPipe, server := net.Pipe()
		client := &mdsTestClientConn{Conn: clientPipe}
		if endpoint == "192.0.2.1:6805" {
			peer := &mdsTestPeer{credential: credential, serverFeatures: clienttest.Profile(mon).Supported, conn: server, client: client, requests: make(chan message.Message, 64), done: make(chan struct{}), errors: make(chan error, 1), cephfs: true}
			peer.sessions.Store(true)
			configure(peer, int(dials.Add(1)))
			peers <- peer
			go peer.serve()
		} else {
			clienttest.MDSMonitorUntilDisconnect(t, server, clienttest.Peer{Role: 1, Release: mon, Credential: credential, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeMDS})
		}
		return client, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, peers, ctx
}

func cephfsOpen(t *testing.T) (*control.Client, *Connection, *Session, *mdsTestPeer, context.Context) {
	t.Helper()
	c, peers, ctx := cephfsTestClient(t)
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
	if err != nil {
		t.Fatal(err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	open := peer.next(t)
	got, err := mdsproto.DecodeClientSession(message.Message{Type: open.Type, Version: 1, CompatVersion: 1, Front: open.Front[:mdsproto.SessionHeadBytes]}, 0)
	if err != nil || got.Op != cephmds.SessionRequestOpen || !bytes.Contains(open.Front, append([]byte{8, 0, 0, 0}, mdsproto.CephFSClientFeatures...)) {
		t.Fatal("CephFS REQUEST_OPEN did not declare the CephFS feature set", err)
	}
	reply := mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false)
	peer.send(t, reply)
	result := awaitSessionOpen(t, ctx, pending)
	if result.err != nil {
		t.Fatal(result.err)
	}
	mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	return c, m, result.session, peer, ctx
}

func cephfsReply(op uint32, tid uint64, result int32, safe bool, trace []byte) message.Message {
	e := wire.Encoder{}
	e.U32(op)
	e.U32(uint32(result))
	e.U32(9)
	b := uint8(0)
	if safe {
		b = 1
	}
	e.U8(b)
	e.U8(0)
	if trace != nil {
		e.U8(1)
	} else {
		e.U8(0)
	}
	e.Bytes(trace)
	e.Bytes(nil)
	e.Bytes(nil)
	return message.Message{Type: ceph.ClientReplyMessage, Version: 1, CompatVersion: 1, Transaction: tid, Front: e.Data}
}

func TestCephFSRequestReplyForwardAndSafety(t *testing.T) {
	c, _, s, peer, ctx := cephfsOpen(t)
	request := Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry, CallerUID: 1000, CallerGID: 1000, OwnerUID: 1000, OwnerGID: 1000,
		Path: cephmds.FilePath{Ino: 1, Path: "file"}, GIDs: []uint64{1000}, MDSMapEpoch: 9}
	call, err := s.Submit(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	sent := peer.next(t)
	wireRequest, err := mdsproto.DecodeClientRequest(sent, 0)
	if err != nil || sent.Transaction != call.Transaction() || wireRequest.Op != cephmds.OpLookup || wireRequest.OldestClientTID != call.Transaction() || wireRequest.Path.Path != "file" || wireRequest.Stamp == (cephmds.Time{}) {
		t.Fatal("request wire", wireRequest, err)
	}
	peer.send(t, cephfsReply(cephmds.OpLookup, call.Transaction(), -2, true, nil))
	reply, err := call.Wait(ctx)
	if err != nil || reply.Result != -2 || !reply.Safe || reply.Transaction != call.Transaction() {
		t.Fatal(reply, err)
	}
	if safe, err := call.WaitSafe(ctx); err != nil || safe.Result != -2 {
		t.Fatal(safe, err)
	}
	// Unsafe then safe on a write; the second request reports the older TID.
	mkdir, err := s.Submit(ctx, Request{Op: cephmds.OpMkdir, Path: cephmds.FilePath{Ino: 1, Path: "d"}})
	if err != nil {
		t.Fatal(err)
	}
	sentMkdir, _ := mdsproto.DecodeClientRequest(peer.next(t), 0)
	rename, err := s.Submit(ctx, Request{Op: cephmds.OpRename, Path: cephmds.FilePath{Ino: 1, Path: "a"}, Path2: cephmds.FilePath{Ino: 1, Path: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	sentRename, _ := mdsproto.DecodeClientRequest(peer.next(t), 0)
	if sentMkdir.OldestClientTID != mkdir.Transaction() || sentRename.OldestClientTID != mkdir.Transaction() {
		t.Fatal("oldest client TID", sentMkdir.OldestClientTID, sentRename.OldestClientTID)
	}
	peer.send(t, cephfsReply(cephmds.OpMkdir, mkdir.Transaction(), 0, false, nil))
	if first, err := mkdir.Wait(ctx); err != nil || first.Safe {
		t.Fatal("unsafe first reply", first, err)
	}
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	if _, err := mkdir.WaitSafe(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("safe reply before journal", err)
	}
	cancel()
	peer.send(t, cephfsReply(cephmds.OpMkdir, mkdir.Transaction(), 0, true, nil))
	if safe, err := mkdir.WaitSafe(ctx); err != nil || !safe.Safe {
		t.Fatal(safe, err)
	}
	f := wire.Encoder{}
	f.U32(1)
	f.U32(1)
	f.U8(1)
	peer.send(t, message.Message{Type: ceph.ClientRequestForwardMessage, Version: 1, CompatVersion: 1, Transaction: rename.Transaction(), Front: f.Data})
	var forwarded *RequestForwardedError
	if _, err := rename.Wait(ctx); !errors.As(err, &forwarded) || forwarded.DestinationMDS != 1 || !forwarded.MustResend {
		t.Fatal("forward", err)
	}
	if _, err := s.Submit(ctx, Request{Op: cephmds.OpGetattr, Flags: cephmds.RequestFlagReplay}); err == nil || err.Error() != "ceph: unsupported MDS request flags" {
		t.Fatal("replay flag admitted", err)
	}
	// Session loss: a pending unsafe write keeps its first reply but the safe
	// outcome becomes unknown; the request is never replayed.
	pending, err := s.Submit(ctx, Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: 1, Path: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	peer.next(t)
	peer.send(t, cephfsReply(cephmds.OpUnlink, pending.Transaction(), 0, false, nil))
	if _, err := pending.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	other, err := s.Submit(ctx, Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 1}})
	if err != nil {
		t.Fatal(err)
	}
	peer.next(t)
	_ = peer.conn.Close()
	var unknown *messenger.OutcomeUnknownError
	if _, err := pending.WaitSafe(ctx); !errors.As(err, &unknown) {
		t.Fatal("safe outcome after loss", err)
	}
	if _, err := other.Wait(ctx); !errors.As(err, &unknown) {
		t.Fatal("pending outcome after loss", err)
	}
	if len(client.Of(c).Calls) != 0 {
		t.Fatal("request slots leaked", len(client.Of(c).Calls))
	}
}

func TestCephFSPushesCountedAndClientAnswers(t *testing.T) {
	_, _, s, peer, ctx := cephfsOpen(t)
	grant := mdsproto.EncodeCaps(cephmds.Caps{Op: cephmds.CapOpGrant, Ino: 0x10000000001, CapID: 3, Seq: 1, Caps: 0x55, Xattrs: []byte{0, 0, 0, 0}, Files: -1, Subdirs: -1}, 0)
	peer.send(t, grant)
	peer.send(t, mdsproto.EncodeLease(cephmds.Lease{Action: cephmds.LeaseRevoke, Mask: 1, Ino: 1, First: 2, Last: mdsproto.NoSnap, Seq: 4, DentryName: "f"}))
	q := wire.Encoder{}
	q.U64(1)
	q.U64(0)
	q.U64(1)
	q.U64(1)
	q.U64(0)
	quota := wire.Encoder{}
	quota.U64(10)
	quota.U64(0)
	q.Struct(1, 1, quota.Data)
	peer.send(t, message.Message{Type: ceph.ClientQuotaMessage, Version: 1, CompatVersion: 1, Front: q.Data})
	ack := mdsproto.EncodeCaps(cephmds.Caps{Op: cephmds.CapOpFlushAck, Ino: 0x10000000001, CapID: 3, Dirty: 1, Files: -1, Subdirs: -1}, 77)
	peer.send(t, ack)
	peer.send(t, snapSplit())
	for i, check := range []func(SessionEvent) bool{
		func(e SessionEvent) bool {
			return e.Caps != nil && e.Caps.Op == cephmds.CapOpGrant && len(e.Caps.Xattrs) == 4
		},
		func(e SessionEvent) bool { return e.Lease != nil && e.Lease.DentryName == "f" },
		func(e SessionEvent) bool { return e.Quota != nil && e.Quota.MaxBytes == 10 },
		func(e SessionEvent) bool {
			return e.Caps != nil && e.Caps.Op == cephmds.CapOpFlushAck && e.Transaction == 77
		},
		func(e SessionEvent) bool {
			return e.Type == ceph.ClientSnapMessage && e.Snap != nil && e.Snap.Op == cephmds.SnapOpSplit && reflect.DeepEqual(e.Snap.SplitInos, []uint64{11}) && bytes.Equal(e.Snap.Trace, []byte{7, 8})
		},
	} {
		event, err := s.Next(ctx)
		if err != nil || !check(event) {
			t.Fatal("push event", i, event, err)
		}
	}
	if s.Status().PushSequence != 5 {
		t.Fatal("push sequence", s.Status().PushSequence)
	}
	if err := s.SendCaps(ctx, cephmds.Caps{Op: cephmds.CapOpUpdate, Ino: 0x10000000001, CapID: 3, Caps: 0x15, Files: -1, Subdirs: -1}, 0); err != nil {
		t.Fatal(err)
	}
	if got, err := mdsproto.DecodeCaps(peer.next(t), 0); err != nil || got.Op != cephmds.CapOpUpdate || got.Caps != 0x15 {
		t.Fatal(got, err)
	}
	if err := s.SendCaps(ctx, cephmds.Caps{Op: cephmds.CapOpGrant, Ino: 0x10000000001, CapID: 3, Caps: 0x15, Files: -1, Subdirs: -1}, 0); err == nil || !strings.Contains(err.Error(), "is not a client operation") {
		t.Fatal("server capability operation sent by client", err)
	}
	if err := s.ReleaseCaps(ctx, []cephmds.CapItem{{Ino: 1, CapID: 3, MigrateSeq: 0, IssueSeq: 1}}, 12); err != nil {
		t.Fatal(err)
	}
	if items, barrier, err := mdsproto.DecodeCapRelease(peer.next(t), 0); err != nil || barrier != 12 || len(items) != 1 {
		t.Fatal(items, barrier, err)
	}
	if err := s.SendLease(ctx, cephmds.Lease{Action: cephmds.LeaseRelease, Ino: 1, Seq: 4, DentryName: "f"}); err != nil {
		t.Fatal(err)
	}
	if lease, err := mdsproto.DecodeLease(peer.next(t), 0); err != nil || lease.Action != cephmds.LeaseRelease {
		t.Fatal(lease, err)
	}
	// A push while closing raises the sequence; REQUEST_CLOSE is resent.
	closed := make(chan error, 1)
	go func() { closed <- s.Close(ctx) }()
	if request := mdsSessionNext(t, peer, cephmds.SessionRequestClose); request.Sequence != 5 {
		t.Fatal("close sequence", request)
	}
	mdsWaitState(t, s, SessionClosing)
	peer.send(t, grant)
	if request := mdsSessionNext(t, peer, cephmds.SessionRequestClose); request.Sequence != 6 {
		t.Fatal("close resend sequence", request)
	}
	peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	if err := clienttest.Receive(t, closed); err != nil {
		t.Fatal(err)
	}
}

func TestCephFSProtocolViolations(t *testing.T) {
	for name, messages := range map[string]func(uint64) []message.Message{
		"op mismatch": func(tid uint64) []message.Message {
			return []message.Message{cephfsReply(cephmds.OpMkdir, tid, 0, true, nil)}
		},
		"unknown future": func(tid uint64) []message.Message {
			return []message.Message{cephfsReply(cephmds.OpGetattr, tid+1000, 0, true, nil)}
		},
		"duplicate unsafe": func(tid uint64) []message.Message {
			return []message.Message{cephfsReply(cephmds.OpGetattr, tid, 0, false, nil), cephfsReply(cephmds.OpGetattr, tid, 0, false, nil)}
		},
		"forward after reply": func(tid uint64) []message.Message {
			f := wire.Encoder{}
			f.U32(1)
			f.U32(1)
			f.U8(1)
			return []message.Message{cephfsReply(cephmds.OpGetattr, tid, 0, false, nil), {Type: ceph.ClientRequestForwardMessage, Version: 1, CompatVersion: 1, Transaction: tid, Front: f.Data}}
		},
		"client cap op": func(uint64) []message.Message {
			return []message.Message{mdsproto.EncodeCaps(cephmds.Caps{Op: cephmds.CapOpUpdate, Files: -1, Subdirs: -1}, 0)}
		},
		"cap release from MDS": func(uint64) []message.Message { m, _ := mdsproto.EncodeCapRelease(nil, 0); return []message.Message{m} },
		"client lease action": func(uint64) []message.Message {
			return []message.Message{mdsproto.EncodeLease(cephmds.Lease{Action: cephmds.LeaseRelease})}
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, m, s, peer, ctx := cephfsOpen(t)
			call, err := s.Submit(ctx, Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 1}})
			if err != nil {
				t.Fatal(err)
			}
			peer.next(t)
			for _, message := range messages(call.Transaction()) {
				peer.send(t, message)
			}
			select {
			case <-m.Done():
			case <-ctx.Done():
				t.Fatal("protocol violation left the MDS connection open", ctx.Err())
			}
			var unknown *messenger.OutcomeUnknownError
			want := message.ErrFrame
			if name == "cap release from MDS" {
				want = ceph.ErrFeatures
			}
			if _, err := call.WaitSafe(ctx); !errors.As(err, &unknown) || !errors.Is(err, want) {
				t.Fatal(err)
			}
		})
	}
}

func TestCephFSFeatureGatesAndDataSegment(t *testing.T) {
	// A server lacking a CephFS Messenger feature is refused at handshake.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := controltest.Options(t, 20, [16]byte{1})
	options.EnableMDS, options.EnableCephFS = true, true
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		clientPipe, server := net.Pipe()
		client := &mdsTestClientConn{Conn: clientPipe}
		if endpoint == "192.0.2.1:6805" {
			peer := &mdsTestPeer{conn: server, client: client, requests: make(chan message.Message, 64), done: make(chan struct{}), errors: make(chan error, 1), cephfs: true, serverFeatures: policy.Features}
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
	if _, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"}); !errors.Is(err, ceph.ErrFeatures) {
		t.Fatal("MDS without CephFS Messenger features admitted", err)
	}
	options.EnableMDS = false
	if _, err := control.Dial(ctx, options); err == nil || err.Error() != "ceph: EnableCephFS requires EnableMDS" {
		t.Fatal("EnableCephFS without EnableMDS admitted", err)
	}

	// The session-only profile refuses CephFS operations locally.
	_, m, peer, ctx2, _ := mdsTestOpen(t)
	s := mdsOpenTestSession(t, ctx2, m, peer, time.Hour)
	if _, err := s.Submit(ctx2, Request{Op: cephmds.OpGetattr}); !errors.Is(err, ErrCephFSDisabled) {
		t.Fatal(err)
	}
	if err := s.SendCaps(ctx2, cephmds.Caps{Op: cephmds.CapOpUpdate}, 0); !errors.Is(err, ErrCephFSDisabled) {
		t.Fatal(err)
	}

	// An OPEN without the request codec features refuses requests; a request
	// data segment travels unchanged.
	c3, peers, ctx3 := cephfsTestClient(t)
	m3, err := Open(ctx3, c3, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
	if err != nil {
		t.Fatal(err)
	}
	peer3 := mdsNextPeer(t, ctx3, peers)
	pending := mdsStartSession(m3, ctx3, SessionOptions{RenewInterval: time.Hour})
	peer3.next(t)
	e := mdsSessionHead(cephmds.SessionOpen, 0)
	e.U32(0)
	e.Bytes([]byte{0xff, 0x01, 0, 0, 0, 0, 0, 0})
	metric := wire.Encoder{}
	metric.Bytes(nil)
	e.Struct(1, 1, metric.Data)
	e.U32(0)
	e.U32(0)
	e.U64(^uint64(0))
	peer3.send(t, message.Message{Type: ceph.ClientSessionMessage, Version: 7, CompatVersion: 1, Front: e.Data})
	old := awaitSessionOpen(t, ctx3, pending)
	if old.err != nil {
		t.Fatal(old.err)
	}
	if _, err := old.session.Submit(ctx3, Request{Op: cephmds.OpGetattr}); !errors.Is(err, ErrRequestFeatures) {
		t.Fatal("MDS without REPLY_ENCODING admitted a request", err)
	}
	_, _, s4, peer4, ctx4 := cephfsOpen(t)
	call, err := s4.Submit(ctx4, Request{Op: cephmds.OpSetxattr, Path: cephmds.FilePath{Ino: 1}, Path2: cephmds.FilePath{Path: "user.k"}, Data: []byte{0, 1, 2}})
	if err != nil {
		t.Fatal(err)
	}
	sent := peer4.next(t)
	got, err := mdsproto.DecodeClientRequest(sent, 0)
	if err != nil || !bytes.Equal(sent.Data, []byte{0, 1, 2}) || !bytes.Equal(got.Data, []byte{0, 1, 2}) || got.Path2.Path != "user.k" {
		t.Fatal("request data segment", got, err)
	}
	peer4.send(t, cephfsReply(cephmds.OpSetxattr, call.Transaction(), 0, true, nil))
	if _, err := call.WaitSafe(ctx4); err != nil {
		t.Fatal(err)
	}
}

func TestCephFSMessengerResumeKeepsSessionAndRequests(t *testing.T) {
	var reconnects []transport.Frame
	c, peers, ctx := cephfsTestClientWith(t, func(peer *mdsTestPeer, dial int) {
		if dial == 2 {
			peer.reconnect = func(f transport.Frame) (transport.Tag, []byte) {
				reconnects = append(reconnects, f)
				// The MDS received REQUEST_OPEN and the first renewal (seq 1,2)
				// but not the request: it must be retransmitted.
				e := wire.Encoder{}
				e.U64(2)
				return transport.SessionReconnectOK, e.Data
			}
		}
	})
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
	if err != nil {
		t.Fatal(err)
	}
	first := mdsNextPeer(t, ctx, peers)
	pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	first.next(t)
	first.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
	opened := awaitSessionOpen(t, ctx, pending)
	if opened.err != nil {
		t.Fatal(opened.err)
	}
	s := opened.session
	mdsSessionNext(t, first, cephmds.SessionRequestRenewCaps)
	call, err := s.Submit(ctx, Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 1}})
	if err != nil {
		t.Fatal(err)
	}
	sent := first.next(t)
	_ = first.conn.Close()
	second := mdsNextPeer(t, ctx, peers)
	resent := second.next(t)
	if resent.Transaction != call.Transaction() || resent.Sequence != sent.Sequence || resent.Type != ceph.ClientRequestMessage {
		t.Fatal("request not retransmitted with its original sequence", resent.Sequence, sent.Sequence)
	}
	if len(reconnects) != 1 {
		t.Fatal("reconnect attempts", len(reconnects))
	}
	d := wire.NewDecoder(reconnects[0].Segments[0])
	codec.DecodeAddresses(d)
	clientCookie, serverCookie, _, connectSeq, inSeq := d.U64(), d.U64(), d.U64(), d.U64(), d.U64()
	if clientCookie == 0 || serverCookie != 0x1020304050607080 || connectSeq != 1 || inSeq != first.seq {
		t.Fatal("reconnect identity", clientCookie, serverCookie, connectSeq, inSeq, first.seq)
	}
	// The MDS continues its own gapless stream on the resumed transport.
	second.seq = first.seq
	second.send(t, cephfsReply(cephmds.OpGetattr, call.Transaction(), 0, true, nil))
	if reply, err := call.WaitSafe(ctx); err != nil || reply.Result != 0 {
		t.Fatal("request did not complete across the resume", reply, err)
	}
	if m.Resumes() != 1 || s.Status().State != SessionOpen || m.session.Err() != nil {
		t.Fatal("resume did not preserve the session", m.Resumes(), s.Status().State, m.session.Err())
	}
	// The replaced transport is not the end of the handle.
	select {
	case <-m.Done():
		t.Fatal("Done closed across a resumed transport fault")
	default:
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close(ctx) }()
	mdsSessionNext(t, second, cephmds.SessionRequestClose)
	second.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	if err := clienttest.Receive(t, closed); err != nil {
		t.Fatal(err)
	}
}

func TestCephFSFlushJournalAndArrivalOrder(t *testing.T) {
	c, _, s, peer, ctx := cephfsOpen(t)
	if got := ClientFeatures(c); !bytes.Equal(got, mdsproto.CephFSClientFeatures) || !bytes.Equal(SessionClientFeatures(), mdsproto.ClientFeatures) {
		t.Fatal("declared feature accessors", got)
	}
	if err := s.FlushJournal(ctx); err != nil {
		t.Fatal(err)
	}
	if flush := mdsSessionNext(t, peer, mdsproto.SessionRequestFlushMDLog); flush.Sequence != 0 || flush.Version != 1 {
		t.Fatal("REQUEST_FLUSH_MDLOG", flush)
	}
	call, err := s.Submit(ctx, Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 1}})
	if err != nil {
		t.Fatal(err)
	}
	peer.next(t)
	peer.send(t, mdsproto.EncodeLease(cephmds.Lease{Action: cephmds.LeaseRevoke, Ino: 1, Seq: 1, DentryName: "a"}))
	peer.send(t, cephfsReply(cephmds.OpGetattr, call.Transaction(), 0, true, nil))
	peer.send(t, mdsSessionReply(cephmds.SessionRecallState, 0))
	lease, err := s.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := call.WaitSafe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	recall, err := s.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Lease == nil || (lease.Arrival >= reply.Arrival || reply.Arrival >= recall.Arrival) || recall.Arrival != reply.Arrival+1 {
		t.Fatal("arrival order across pushes, replies and session events", lease.Arrival, reply.Arrival, recall.Arrival)
	}
}

func TestCephFSResubmitForwardedKeepsTIDOnDestinationRank(t *testing.T) {
	c, peers, ctx := cephfsTestClientWith(t, func(peer *mdsTestPeer, dial int) {
		if dial == 2 {
			peer.rank = 1
		}
	})
	open := func(target Target) (*Session, *mdsTestPeer) {
		m, err := Open(ctx, c, target)
		if err != nil {
			t.Fatal(err)
		}
		peer := mdsNextPeer(t, ctx, peers)
		pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
		peer.next(t)
		peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
		got := awaitSessionOpen(t, ctx, pending)
		if got.err != nil {
			t.Fatal(got.err)
		}
		mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
		return got.session, peer
	}
	s0, p0 := open(Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
	s1, p1 := open(Target{FilesystemID: 7, Rank: 1, Address: "v2:192.0.2.1:6805/0"})
	// A forward starts the first attempt on its destination rank even when
	// the source request had already retried. Keep the opaque setxattr
	// payload, credentials and original logical request identity unchanged.
	request := Request{Op: cephmds.OpSetxattr, Retry: 3, Forward: 1,
		Path: cephmds.FilePath{Ino: 1, Path: "pinned"}, Path2: cephmds.FilePath{Path: "user.forwarded"},
		Stamp: cephmds.Time{Seconds: 7, Nanoseconds: 17}, Data: []byte{0, 255, 7, 0, 'x'},
		CallerUID: 1000, CallerGID: 1001, OwnerUID: 1002, OwnerGID: 1003, GIDs: []uint64{1001, 1004}}
	request.Args[0] = 1 // Raw setxattr CREATE flag, owned by the caller.
	call, err := s0.Submit(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	originalFrame := p0.next(t)
	original, err := mdsproto.DecodeClientRequest(originalFrame, 0)
	if err != nil || original.Retry != 3 || original.Forward != 1 || !bytes.Equal(original.Data, request.Data) {
		t.Fatal("source request did not carry the intended retried payload", original, err)
	}
	f := wire.Encoder{}
	f.U32(1)
	f.U32(2)
	f.U8(1)
	p0.send(t, message.Message{Type: ceph.ClientRequestForwardMessage, Version: 1, CompatVersion: 1, Transaction: call.Transaction(), Front: f.Data})
	var forwarded *RequestForwardedError
	if _, err := call.Wait(ctx); !errors.As(err, &forwarded) || forwarded.Arrival == 0 {
		t.Fatal("forward", err)
	}
	if _, err := s0.ResubmitForwarded(ctx, call); err == nil || err.Error() != "ceph: forwarded call does not belong to another session of this client" {
		t.Fatal("resubmitted on the forwarding session", err)
	}
	resent, err := s1.ResubmitForwarded(ctx, call)
	if err != nil {
		t.Fatal(err)
	}
	resentFrame := p1.next(t)
	wireRequest, err := mdsproto.DecodeClientRequest(resentFrame, 0)
	// Pinned Client.cc:2854 resets retry_attempt on forward; its native
	// request builder at :2805 encodes zero before incrementing that counter.
	want := original
	want.Retry, want.Forward = 0, 2
	if err != nil || resent.Transaction() != call.Transaction() || resentFrame.Transaction != originalFrame.Transaction || !reflect.DeepEqual(wireRequest, want) {
		t.Fatal("forward resubmission must reset retry while preserving the original wire payload, TID and stamp", wireRequest, err)
	}
	if _, err := s1.ResubmitForwarded(ctx, call); err == nil || err.Error() != "ceph: only a forwarded call can be resubmitted once" {
		t.Fatal("forwarded call resubmitted twice", err)
	}
	p1.send(t, cephfsReply(request.Op, call.Transaction(), 0, true, nil))
	if reply, err := resent.WaitSafe(ctx); err != nil || reply.Transaction != call.Transaction() {
		t.Fatal(reply, err)
	}
}

func TestCephFSCompletedCreateConversion(t *testing.T) {
	for _, tc := range []struct {
		request Request
		op      uint32
		want    bool
	}{
		{Request{Op: cephmds.OpMkdir, Retry: 1, Flags: cephmds.RequestFlagWantDentry}, cephmds.OpLookup, true},
		{Request{Op: cephmds.OpMknod, Retry: 2}, cephmds.OpGetattr, true},
		{Request{Op: cephmds.OpSymlink, Retry: 1, Flags: cephmds.RequestFlagWantDentry}, cephmds.OpLookup, true},
		{Request{Op: cephmds.OpMkdir, Retry: 1, Flags: cephmds.RequestFlagWantDentry}, cephmds.OpGetattr, false},
		{Request{Op: cephmds.OpMkdir, Retry: 1}, cephmds.OpLookup, false},
		{Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry}, cephmds.OpLookup, false},
		{Request{Op: cephmds.OpMkdir, Retry: 1, Flags: cephmds.RequestFlagWantDentry | cephmds.RequestFlagReplay}, cephmds.OpLookup, false},
		{Request{Op: cephmds.OpCreate, Retry: 1, Flags: cephmds.RequestFlagWantDentry}, cephmds.OpLookup, false},
		{Request{Op: cephmds.OpRename, Retry: 1, Flags: cephmds.RequestFlagWantDentry}, cephmds.OpLookup, false},
	} {
		if got := convertedCompletedReply(tc.request, tc.op); got != tc.want {
			t.Fatalf("op %#x retry %d flags %#x answered as %#x: %v", tc.request.Op, tc.request.Retry, tc.request.Flags, tc.op, got)
		}
	}
	_, _, s, peer, ctx := cephfsOpen(t)
	mkdir, err := s.Submit(ctx, Request{Op: cephmds.OpMkdir, Retry: 1, Flags: cephmds.RequestFlagWantDentry, Path: cephmds.FilePath{Ino: 1, Path: "d"}})
	if err != nil {
		t.Fatal(err)
	}
	peer.next(t)
	peer.send(t, cephfsReply(cephmds.OpLookup, mkdir.Transaction(), 0, true, nil))
	if reply, err := mkdir.WaitSafe(ctx); err != nil || reply.Op != cephmds.OpLookup || !reply.Safe {
		t.Fatal("converted completed MKDIR", reply, err)
	}
	fresh, err := s.Submit(ctx, Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry, Path: cephmds.FilePath{Ino: 1, Path: "e"}})
	if err != nil {
		t.Fatal(err)
	}
	peer.next(t)
	peer.send(t, cephfsReply(cephmds.OpLookup, fresh.Transaction(), 0, true, nil))
	var unknown *messenger.OutcomeUnknownError
	if _, err := fresh.WaitSafe(ctx); !errors.As(err, &unknown) {
		t.Fatal("first-attempt MKDIR answered as LOOKUP accepted", err)
	}
}

func snapSplit() message.Message {
	e := wire.Encoder{}
	e.U32(cephmds.SnapOpSplit)
	e.U64(10)
	e.U32(1) // split inode count
	e.U32(0) // realm count
	e.U32(2) // trace length
	e.U64(11)
	e.Raw([]byte{7, 8})
	return message.Message{Type: ceph.ClientSnapMessage, Version: 1, CompatVersion: 1, Front: e.Data}
}
