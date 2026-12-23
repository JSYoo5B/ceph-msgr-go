package mds

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func mdsReclaimReplyMessage(result int32, epoch uint32, addrs ...ceph.Address) message.Message {
	e := wire.Encoder{}
	e.U32(uint32(result))
	e.U32(epoch)
	codec.EncodeAddresses(&e, addrs)
	return message.Message{Type: ceph.ClientReclaimReplyMessage, Version: 1, CompatVersion: 1, Front: e.Data}
}

func mdsOpenUUIDSession(t *testing.T, ctx context.Context, m *Connection, peer *mdsTestPeer, uuid string) *Session {
	t.Helper()
	peer.sessions.Store(true)
	pending := mdsStartSession(m, ctx, SessionOptions{Metadata: map[string]string{"entity_id": "test", "uuid": uuid}, RenewInterval: time.Hour})
	if request := peer.next(t); request.Type != ceph.ClientSessionMessage || request.Version != 7 {
		t.Fatal("REQUEST_OPEN envelope", request.Type, request.Version)
	}
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, map[string]string{}, 0, true))
	got := <-pending
	if got.err != nil {
		t.Fatal(got.err)
	}
	renew := mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	peer.send(t, mdsSessionReply(cephmds.SessionRenewCaps, renew.Sequence))
	return got.session
}

func TestMDSReclaimRoundTripAndFinish(t *testing.T) {
	_, m, peer, ctx, _ := mdsTestOpen(t)
	s := mdsOpenUUIDSession(t, ctx, m, peer, "own-uuid")
	target := ceph.Address{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.8:0")}
	done := make(chan struct {
		r cephmds.ReclaimReply
		e error
	}, 1)
	go func() {
		r, e := s.Reclaim(ctx, "victim-uuid")
		done <- struct {
			r cephmds.ReclaimReply
			e error
		}{r, e}
	}()
	sent := peer.next(t)
	wantFront, err := mdsproto.EncodeReclaim("victim-uuid", cephmds.ReclaimReset)
	if err != nil || sent.Type != ceph.ClientReclaimMessage || !bytes.Equal(sent.Front, wantFront.Front) || sent.Version != 1 || sent.Transaction != 0 {
		t.Fatalf("reclaim wire %+v", sent)
	}
	if _, err := s.Reclaim(ctx, "second"); !errors.Is(err, ErrReclaimPending) {
		t.Fatal("a second concurrent reclaim was admitted", err)
	}
	peer.send(t, mdsReclaimReplyMessage(0, 55, target))
	got := <-done
	if got.e != nil || got.r.Result != 0 || got.r.Epoch != 55 || len(got.r.Addresses) != 1 || got.r.Addresses[0].Nonce != 77 || got.r.Addresses[0].Endpoint != target.Endpoint {
		t.Fatalf("reply %+v %v", got.r, got.e)
	}
	if s.Status().State != SessionOpen {
		t.Fatal("reclaim changed the session state", s.Status().State)
	}
	if err := s.FinishReclaim(ctx); err != nil {
		t.Fatal(err)
	}
	finish := peer.next(t)
	wantFinish, _ := mdsproto.EncodeReclaim("", cephmds.ReclaimFinish)
	if finish.Type != ceph.ClientReclaimMessage || !bytes.Equal(finish.Front, wantFinish.Front) {
		t.Fatalf("finish wire %+v", finish)
	}
}

func TestMDSReclaimRefusalsAndUnknownOutcomes(t *testing.T) {
	_, m, peer, ctx, _ := mdsTestOpen(t)
	s := mdsOpenUUIDSession(t, ctx, m, peer, "own-uuid")
	for name, uuid := range map[string]string{"empty": ""} {
		if _, err := s.Reclaim(ctx, uuid); err == nil {
			t.Fatal("invalid uuid accepted", name)
		}
	}
	if _, err := s.Reclaim(ctx, "own-uuid"); !errors.Is(err, ErrReclaimSelf) {
		t.Fatal("self reclaim accepted", err)
	}
	// An unanswered reclaim whose wait is cancelled is an unknown outcome; its
	// late reply is ignored and the session survives.
	waitCtx, cancel := context.WithCancel(ctx)
	failed := make(chan error, 1)
	go func() { _, err := s.Reclaim(waitCtx, "victim"); failed <- err }()
	peer.next(t)
	cancel()
	var unknown *messenger.OutcomeUnknownError
	if err := <-failed; !errors.As(err, &unknown) {
		t.Fatal("cancelled reclaim wait is not an unknown outcome", err)
	}
	peer.send(t, mdsReclaimReplyMessage(0, 1))
	// An ordered event proves dispatch advanced beyond the late reply.
	peer.send(t, mdsSessionReply(cephmds.SessionRecallState, 0))
	if _, err := s.Next(ctx); err != nil {
		t.Fatal(err)
	}
	if s.Status().State != SessionOpen {
		t.Fatal("a late reclaim reply ended the session", s.Status().State, s.Err())
	}
	// The abandoned reclaim's reply cannot be told from a new one's, so the
	// session refuses further reclaims instead of risking a mismatched answer.
	if _, err := s.Reclaim(ctx, "victim"); !errors.Is(err, ErrReclaimUncertain) {
		t.Fatal("a reclaim after an abandoned one was admitted", err)
	}
	if err := s.FinishReclaim(ctx); err != nil {
		t.Fatal("finish is independent of the abandoned reclaim", err)
	}
}

func TestMDSReclaimMalformedReplyEndsTheSession(t *testing.T) {
	_, m, peer, ctx, _ := mdsTestOpen(t)
	s := mdsOpenUUIDSession(t, ctx, m, peer, "own-uuid")
	bad := mdsReclaimReplyMessage(0, 1)
	bad.Front = append(bad.Front, 1)
	waiting := make(chan error, 1)
	go func() { _, err := s.Reclaim(ctx, "victim"); waiting <- err }()
	peer.next(t)
	peer.send(t, bad)
	var unknown *messenger.OutcomeUnknownError
	if err := <-waiting; !errors.As(err, &unknown) {
		t.Fatal("malformed reply did not end the reclaim as unknown", err)
	}
	mdsWaitState(t, s, SessionLost)
}

func TestMDSReclaimRequiresAnOpenSessionWithTheFeature(t *testing.T) {
	_, m, peer, ctx, _ := mdsTestOpen(t)
	peer.sessions.Store(true)
	pending := mdsStartSession(m, ctx, SessionOptions{Metadata: map[string]string{"entity_id": "test"}, RenewInterval: time.Hour})
	peer.next(t)
	// An OPEN advertising only the low features lacks RECLAIM_CLIENT.
	open := mdsSessionV7(cephmds.SessionOpen, 0, map[string]string{}, 0, true)
	open.Front = bytes.Replace(open.Front, []byte{8, 0, 0, 0, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0}, []byte{8, 0, 0, 0, 0xff, 0x01, 0, 0, 0, 0, 0, 0}, 1)
	peer.send(t, open)
	got := <-pending
	if got.err != nil {
		t.Fatal(got.err)
	}
	s := got.session
	if _, err := s.Reclaim(ctx, "victim"); !errors.Is(err, ErrReclaimUnsupported) {
		t.Fatal("reclaim sent to an MDS without RECLAIM_CLIENT", err)
	}
	if err := s.FinishReclaim(ctx); !errors.Is(err, ErrReclaimUnsupported) {
		t.Fatal("finish sent to an MDS without RECLAIM_CLIENT", err)
	}
}

func TestMDSReclaimEPERMFencesDuplicateReply(t *testing.T) {
	_, m, peer, ctx, _ := mdsTestOpen(t)
	s := mdsOpenUUIDSession(t, ctx, m, peer, "own")
	done := make(chan error, 1)
	go func() {
		reply, err := s.Reclaim(ctx, "foreign")
		if err == nil && (reply.Result != -1 || reply.Epoch != 42) {
			err = errors.New("lost the original EPERM reply")
		}
		done <- err
	}()
	peer.next(t)
	peer.send(t, mdsReclaimReplyMessage(-1, 42))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		if _, err := s.Reclaim(ctx, "next"); !errors.Is(err, ErrReclaimUncertain) {
			t.Fatal("reclaim admitted after EPERM", err)
		}
	}
	check()
	peer.send(t, mdsReclaimReplyMessage(-1, 43))
	peer.send(t, mdsSessionReply(cephmds.SessionRecallState, 0))
	if _, err := s.Next(ctx); err != nil {
		t.Fatal(err)
	}
	check()
}
