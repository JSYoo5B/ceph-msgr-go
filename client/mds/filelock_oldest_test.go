package mds

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// These are deterministic synthetic wire captures, not native lock tests.
// Client.cc:2131 and 2277 exclude only SETFILELOCK from oldest_tid. The MDS
// likewise excludes it from journaled completed requests (Server.cc:2365).
func filelockOldestSubmit(t *testing.T, ctx context.Context, s *Session, p *mdsTestPeer, request Request) (*RequestCall, cephmds.ClientRequest) {
	t.Helper()
	call, err := s.Submit(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	return call, filelockOldestCapture(t, p, call)
}

func filelockOldestCapture(t *testing.T, p *mdsTestPeer, call *RequestCall) cephmds.ClientRequest {
	t.Helper()
	message := p.next(t)
	request, err := mdsproto.DecodeClientRequest(message, 0)
	if err != nil || message.Transaction != call.Transaction() {
		t.Fatal("captured request has wrong wire body or TID", message.Transaction, err)
	}
	// Check the independently located packed-head field as well as decoding.
	if len(message.Front) < 10 || binary.LittleEndian.Uint64(message.Front[2:10]) != request.OldestClientTID {
		t.Fatal("decoded oldest TID differs from its packed wire field")
	}
	return request
}

func filelockOldestComplete(t *testing.T, ctx context.Context, p *mdsTestPeer, call *RequestCall) {
	t.Helper()
	p.send(t, cephfsReply(call.op, call.Transaction(), 0, true, nil))
	if _, err := call.WaitSafe(ctx); err != nil {
		t.Fatal(err)
	}
}

func filelockOldestWant(t *testing.T, label string, got cephmds.ClientRequest, want uint64) {
	t.Helper()
	if got.OldestClientTID != want {
		t.Errorf("%s: wire oldest_client_tid=%d, want %d (op %#x)", label, got.OldestClientTID, want, got.Op)
	}
}

func TestMDSFilelockOldestSkipsOnlySetFilelock(t *testing.T) {
	_, _, s, p, ctx := cephfsOpen(t)
	lock1, request := filelockOldestSubmit(t, ctx, s, p, Request{Op: cephmds.OpSetFileLock})
	filelockOldestWant(t, "lock alone", request, 0)
	ordinary1, request := filelockOldestSubmit(t, ctx, s, p, Request{Op: cephmds.OpSetxattr})
	filelockOldestWant(t, "ordinary after older lock", request, ordinary1.Transaction())
	lock2, request := filelockOldestSubmit(t, ctx, s, p, Request{Op: cephmds.OpSetFileLock})
	filelockOldestWant(t, "lock while ordinary pending", request, ordinary1.Transaction())
	ordinary2, request := filelockOldestSubmit(t, ctx, s, p, Request{Op: cephmds.OpGetattr})
	filelockOldestWant(t, "two ordinary pending", request, ordinary1.Transaction())
	filelockOldestComplete(t, ctx, p, ordinary1)
	ordinary3, request := filelockOldestSubmit(t, ctx, s, p, Request{Op: cephmds.OpGetFileLock})
	filelockOldestWant(t, "GETFILELOCK remains ordinary", request, ordinary2.Transaction())
	filelockOldestComplete(t, ctx, p, ordinary2)
	filelockOldestComplete(t, ctx, p, ordinary3)
	// A read-only operation still participates, including WANT_DENTRY. The
	// product's existing refusal of caller ASYNC is outside this correction.
	ordinary4, request := filelockOldestSubmit(t, ctx, s, p, Request{Op: cephmds.OpGetattr, Flags: cephmds.RequestFlagWantDentry})
	filelockOldestWant(t, "ordinary after completed requests", request, ordinary4.Transaction())
	filelockOldestComplete(t, ctx, p, ordinary4)
	filelockOldestComplete(t, ctx, p, lock1)
	lock3, request := filelockOldestSubmit(t, ctx, s, p, Request{Op: cephmds.OpSetFileLock})
	filelockOldestWant(t, "only locks remain", request, 0)
	filelockOldestComplete(t, ctx, p, lock2)
	filelockOldestComplete(t, ctx, p, lock3)
}

func TestMDSFilelockOldestForwardedOrdinarySkipsDestinationLock(t *testing.T) {
	c, peers, ctx := forwardBindingClient(t)
	source, p0 := openForwardBindingSession(t, c, peers, ctx, 7, 0, "17")
	destination, p1 := openForwardBindingSession(t, c, peers, ctx, 7, 1, "0")
	lock, _ := filelockOldestSubmit(t, ctx, destination, p1, Request{Op: cephmds.OpSetFileLock})
	call, original := filelockOldestSubmit(t, ctx, source, p0, Request{Op: cephmds.OpGetattr, Stamp: cephmds.Time{Seconds: 7, Nanoseconds: 11}})
	f := wire.Encoder{}
	f.U32(1)
	f.U32(1)
	f.U8(1)
	p0.send(t, message.Message{Type: ceph.ClientRequestForwardMessage, Version: 1, CompatVersion: 1, Transaction: call.Transaction(), Front: f.Data})
	if _, err := call.Wait(ctx); err == nil {
		t.Fatal("source did not forward the request")
	}
	resent, err := destination.ResubmitForwarded(ctx, call)
	if err != nil {
		t.Fatal(err)
	}
	request := filelockOldestCapture(t, p1, resent)
	filelockOldestWant(t, "forwarded ordinary after destination lock", request, call.Transaction())
	if request.Stamp != original.Stamp || request.Op != original.Op || resent.Transaction() != call.Transaction() || request.Forward != 1 || request.Retry != 0 {
		t.Fatal("oldest calculation changed forwarded request identity or attempts", request)
	}
	filelockOldestComplete(t, ctx, p1, resent)
	filelockOldestComplete(t, ctx, p1, lock)
}

func TestMDSFilelockOldestExplicitReconnectResubmission(t *testing.T) {
	c, peers, ctx := cephfsTestClient(t)
	previous, p0 := openForwardBindingSession(t, c, peers, ctx, 7, 0, "17")
	lock, _ := filelockOldestSubmit(t, ctx, previous, p0, Request{Op: cephmds.OpSetFileLock})
	older, _ := filelockOldestSubmit(t, ctx, previous, p0, Request{Op: cephmds.OpMkdir})
	ordinary, original := filelockOldestSubmit(t, ctx, previous, p0, Request{Op: cephmds.OpSetxattr, Stamp: cephmds.Time{Seconds: 17, Nanoseconds: 23}})
	p0.send(t, cephfsReply(ordinary.op, ordinary.Transaction(), 0, false, nil))
	if reply, err := ordinary.Wait(ctx); err != nil || reply.Safe {
		t.Fatal("could not establish the unsafe ordinary request", reply, err)
	}
	_ = p0.conn.Close()
	select {
	case <-previous.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-peers: // the explicit RESET answer to Messenger resume
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := previous.conn.Close(); err != nil {
		t.Fatal(err)
	}
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/0"})
	if err != nil {
		t.Fatal(err)
	}
	var peer *mdsTestPeer
	select {
	case peer = <-peers:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	type result struct {
		s     *Session
		calls []*RequestCall
		err   error
	}
	done := make(chan result, 1)
	go func() {
		s, calls, err := m.ReconnectSession(ctx, previous, ReconnectState{Resubmit: []*RequestCall{lock, ordinary, older}}, SessionOptions{RenewInterval: time.Hour})
		done <- result{s, calls, err}
	}()
	lockFrame := peer.next(t)
	lockWire, err := mdsproto.DecodeClientRequest(lockFrame, 0)
	if err != nil || lockFrame.Transaction != lock.Transaction() {
		t.Fatal("reconnected lock changed its TID or wire format", lockFrame, err)
	}
	filelockOldestWant(t, "first reconnect lock", lockWire, older.Transaction())
	ordinaryFrame := peer.next(t)
	ordinaryWire, err := mdsproto.DecodeClientRequest(ordinaryFrame, 0)
	if err != nil || ordinaryFrame.Transaction != ordinary.Transaction() {
		t.Fatal("replayed ordinary changed its TID or wire format", ordinaryFrame, err)
	}
	filelockOldestWant(t, "replayed ordinary after reconnect lock", ordinaryWire, older.Transaction())
	olderWire := filelockOldestCapture(t, peer, older)
	filelockOldestWant(t, "older unanswered request after unsafe replay", olderWire, older.Transaction())
	if lockWire.Flags&cephmds.RequestFlagReplay != 0 || lockWire.Retry != 1 || ordinaryWire.Flags&cephmds.RequestFlagReplay == 0 || ordinaryWire.Retry != 1 || ordinaryWire.Stamp != original.Stamp {
		t.Fatal("oldest exception changed explicit replay policy, attempts or stamp", lockWire, ordinaryWire)
	}
	if reconnect := peer.next(t); reconnect.Type != ceph.ClientReconnectMessage {
		t.Fatal("explicit resubmissions did not precede reconnect", reconnect.Type)
	}
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
	var got result
	select {
	case got = <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got.err != nil || got.s == nil || len(got.calls) != 3 {
		t.Fatal("explicit reconnect did not return all calls", got.err)
	}
	mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	for _, call := range got.calls {
		filelockOldestComplete(t, ctx, peer, call)
	}
}
