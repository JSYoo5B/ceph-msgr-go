package mds

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// mdsSessionV5 is the OPEN of a Quincy MDS, which ends after the flags.
func mdsSessionV5() message.Message {
	return sessionMessage(cephmds.SessionOpen, 0, nil, 0, false, clienttest.Profile(17))
}

const setattrMode = 1 << 0

func setattrRequest(mask uint32) Request {
	r := Request{Op: cephmds.OpSetattr, Path: cephmds.FilePath{Ino: 5}}
	binary.LittleEndian.PutUint32(r.Args[0:], 0o600)
	binary.LittleEndian.PutUint32(r.Args[44:], mask)
	return r
}

// TestFscryptFieldsNeedReef uses a synthetic MDS peer. It checks that a refused
// message does not reach the peer: the first message after the refusals is the
// next one that was sent without the fields. The MDS mask alone controls support.
func TestFscryptFieldsNeedReef(t *testing.T) {
	for _, tc := range []struct {
		name    string
		release uint8
		open    message.Message
		refused bool
	}{
		{"Quincy cluster", 17, mdsSessionV5(), true},
		{"Quincy MDS after the MON upgrade", 18, mdsSessionV5(), true},
		{"Quincy minimum with a later MDS", 17, sessionMessage(cephmds.SessionOpen, 0, nil, 0, false, clienttest.Profile(18)), false},
		{"Reef cluster", 18, sessionMessage(cephmds.SessionOpen, 0, nil, 0, false, clienttest.Profile(18)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mds := byte(18)
			if tc.open.Version == 5 {
				mds = 17
			}
			c, peers, ctx := cephfsCluster(t, tc.release, func(p *mdsTestPeer, _ int) { p.serverFeatures = clienttest.Profile(mds).Supported }, nil)
			m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
			if err != nil {
				t.Fatal(err)
			}
			peer := mdsNextPeer(t, ctx, peers)
			pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
			peer.next(t)
			peer.send(t, tc.open)
			opened := <-pending
			if opened.err != nil {
				t.Fatal(opened.err)
			}
			mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
			s := opened.session
			if auths := s.Status().Open.CapAuths; (auths == nil) != (tc.open.Version == 5) {
				t.Errorf("cap auths %#v after OPEN version %d", auths, tc.open.Version)
			}
			for _, blobs := range [][2][]byte{{{1}, nil}, {nil, {2}}} {
				call, err := s.Submit(ctx, Request{Op: cephmds.OpSetattr, FscryptAuth: blobs[0], FscryptFile: blobs[1]})
				if errors.Is(err, ceph.ErrRelease) != tc.refused || (call == nil) != tc.refused {
					t.Fatal("request", blobs, call, err)
				}
				err = s.SendCaps(ctx, cephmds.Caps{Op: cephmds.CapOpUpdate, Ino: 5, Dirty: 1, FscryptAuth: blobs[0], FscryptFile: blobs[1]}, 9)
				if errors.Is(err, ceph.ErrRelease) != tc.refused || err != nil && !tc.refused {
					t.Fatal("cap update", blobs, err)
				}
				if tc.refused {
					continue
				}
				request, err := mdsproto.DecodeClientRequest(peer.next(t), 0)
				if err != nil || len(request.FscryptAuth) != len(blobs[0]) || len(request.FscryptFile) != len(blobs[1]) {
					t.Fatal("sent request", request, err)
				}
				caps, err := mdsproto.DecodeCaps(peer.next(t), 0)
				if err != nil || len(caps.FscryptAuth) != len(blobs[0]) || len(caps.FscryptFile) != len(blobs[1]) {
					t.Fatal("sent caps", caps, err)
				}
			}
			// A SETATTR selects the attributes by its mask, so an empty field is
			// a value too. Without either bit it is an ordinary request.
			for _, mask := range []uint32{setattrMode | setattrFscryptAuth, setattrMode | setattrFscryptFile, setattrFscryptAuth, setattrFscryptFile, setattrMode} {
				refused := tc.refused && mask != setattrMode
				call, err := s.Submit(ctx, setattrRequest(mask))
				if errors.Is(err, ceph.ErrRelease) != refused || (call == nil) != refused {
					t.Fatalf("setattr with mask %#x: %v %v", mask, call, err)
				}
				if refused {
					continue
				}
				if request, err := mdsproto.DecodeClientRequest(peer.next(t), 0); err != nil || request.Op != cephmds.OpSetattr || request.Args != setattrRequest(mask).Args {
					t.Fatalf("sent setattr with mask %#x: %v %v", mask, request, err)
				}
				peer.send(t, cephfsReply(cephmds.OpSetattr, call.Transaction(), 0, true, nil))
				if _, err := call.WaitSafe(ctx); err != nil {
					t.Fatal(err)
				}
			}
			// The same bits mean something else in the arguments of another request.
			other := setattrRequest(setattrFscryptAuth)
			other.Op = cephmds.OpGetattr
			call, err := s.Submit(ctx, other)
			if err != nil {
				t.Fatal(err)
			}
			if request, err := mdsproto.DecodeClientRequest(peer.next(t), 0); err != nil || request.Op != cephmds.OpGetattr {
				t.Fatal("a refused setattr was sent", request.Op, err)
			}
			peer.send(t, cephfsReply(cephmds.OpGetattr, call.Transaction(), 0, true, nil))
			if _, err := call.WaitSafe(ctx); err != nil {
				t.Fatal(err)
			}
			// Empty fields say nothing that the MDS could ignore.
			if err := s.SendCaps(ctx, cephmds.Caps{Op: cephmds.CapOpUpdate, Ino: 6, Dirty: 1, FscryptAuth: []byte{}}, 10); err != nil {
				t.Fatal(err)
			}
			if sent := peer.next(t); sent.Type != ceph.ClientCapsMessage || sent.Transaction != 10 {
				t.Fatal("a refused message was sent", sent.Type, sent.Transaction)
			}
			if _, err := s.Submit(ctx, Request{Op: cephmds.OpGetattr}); err != nil {
				t.Fatal(err)
			}
			if request, err := mdsproto.DecodeClientRequest(peer.next(t), 0); err != nil || request.Op != cephmds.OpGetattr {
				t.Fatal("a refused request was sent", request.Op, err)
			}
		})
	}
}

// lateOpen delivers the OPEN of the MDS at the first check of the context inside
// SendCaps, after everything that SendCaps decided before it.
type lateOpen struct {
	context.Context
	deliver func()
}

func (c lateOpen) Err() error {
	c.deliver()
	return c.Context.Err()
}

// TestFscryptCapsWaitForTheFirstOpen uses a synthetic peer. The OPEN of
// a Quincy MDS behind Reef MONs arrives while SendCaps runs on a session
// whose OpenSession was cancelled.
func TestFscryptCapsWaitForTheFirstOpen(t *testing.T) {
	for _, closing := range []bool{false, true} {
		t.Run(map[bool]string{false: "opening", true: "closing"}[closing], func(t *testing.T) {
			c, peers, ctx := cephfsCluster(t, 18, func(p *mdsTestPeer, _ int) { p.serverFeatures = clienttest.Profile(17).Supported }, nil)
			m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
			if err != nil {
				t.Fatal(err)
			}
			peer := mdsNextPeer(t, ctx, peers)
			short, cancel := context.WithCancel(ctx)
			pending := mdsStartSession(m, short, SessionOptions{RenewInterval: time.Hour})
			peer.next(t)
			cancel()
			got := <-pending
			s := got.session
			if s == nil || s.Status().State != SessionOpening {
				t.Fatal(got.err)
			}
			closed := make(chan error, 1)
			if closing {
				go func() { closed <- s.Close(ctx) }()
				mdsSessionNext(t, peer, cephmds.SessionRequestClose)
				mdsWaitState(t, s, SessionClosing)
			}
			delivered := false
			deliver := func() {
				if delivered {
					return
				}
				delivered = true
				peer.send(t, mdsSessionV5())
				if _, err := s.WaitOpen(ctx); err != nil {
					t.Error(err)
				}
				if !closing {
					mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
				}
			}
			update := cephmds.Caps{Op: cephmds.CapOpUpdate, Ino: 5, Dirty: 1, FscryptFile: []byte{2}}
			if err := s.SendCaps(lateOpen{ctx, deliver}, update, 9); !errors.Is(err, ErrSessionNotOpen) {
				t.Error("cap update before the first OPEN", err)
			}
			deliver()
			if err := s.SendCaps(ctx, update, 9); !errors.Is(err, ceph.ErrRelease) {
				t.Error("cap update after the OPEN of a Quincy MDS", err)
			}
			update.FscryptFile = nil
			if err := s.SendCaps(ctx, update, 10); err != nil {
				t.Fatal(err)
			}
			if sent := peer.next(t); sent.Type != ceph.ClientCapsMessage || sent.Transaction != 10 {
				t.Fatal("a refused message was sent", sent.Type, sent.Transaction)
			}
			if closing {
				peer.send(t, mdsSessionReply(cephmds.SessionClose, 0))
				if err := <-closed; err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// TestReconnectRefusesFscryptFlushBeforeSending uses a synthetic peer. The flush
// without the fields comes first, so a check of each entry on its own would
// already have sent it.
func TestReconnectRefusesFscryptFlushBeforeSending(t *testing.T) {
	c, lost, peers, ctx := lostSessionOn(t, 0, 18, 18, 17)
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/0"})
	if err != nil {
		t.Fatal(err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	flushes := reconnectTestCapFlushes()
	flushes[0], flushes[1] = flushes[1], flushes[0]
	options := SessionOptions{RenewInterval: time.Hour}
	if s, calls, err := m.ReconnectSession(ctx, lost, ReconnectState{PendingCapFlushes: flushes}, options); s != nil || calls != nil || !errors.Is(err, ceph.ErrRelease) {
		t.Fatal("reconnect with fscrypt fields", s, calls, err)
	}
	// Put an ordinary call before the invalid one to catch a partial resend.
	plain := lostSetattr(lost, 7, setattrRequest(setattrMode))
	for _, r := range []Request{setattrRequest(setattrFscryptAuth), {Op: cephmds.OpSetattr, FscryptFile: []byte{2}}} {
		state := ReconnectState{Resubmit: []*RequestCall{plain, lostSetattr(lost, 8, r)}}
		if s, calls, err := m.ReconnectSession(ctx, lost, state, options); s != nil || calls != nil || !errors.Is(err, ceph.ErrRelease) || len(m.client.core.Calls) != 0 {
			t.Fatal("fscrypt resend admitted", s, calls, err)
		}
	}
	pending := make(chan mdsSessionOpenResult, 1)
	go func() {
		s, _, err := m.ReconnectSession(ctx, lost, ReconnectState{PendingCapFlushes: flushes[:1]}, options)
		pending <- mdsSessionOpenResult{s, err}
	}()
	if sent := peer.next(t); sent.Type != ceph.ClientCapsMessage || sent.Transaction != flushes[0].FlushTID {
		t.Fatal("first message", sent.Type, sent.Transaction)
	}
	if sent := peer.next(t); sent.Type != ceph.ClientReconnectMessage {
		t.Fatal("the refused reconnect sent a message", sent.Type)
	}
	peer.send(t, mdsSessionV5())
	if opened := <-pending; opened.err != nil {
		t.Fatal(opened.err)
	}
}

// A synthetic call with an unknown outcome lets the test exercise resend admission
// independently of which requests a previous client would have submitted.
func lostSetattr(s *Session, tid uint64, r Request) *RequestCall {
	return &RequestCall{session: s, transaction: tid, op: r.Op, request: r, resolved: true, err: &messenger.OutcomeUnknownError{Cause: messenger.ErrClosed}}
}

func TestReconnectToReefPreservesFscryptBeforeOpen(t *testing.T) {
	c, lost, peers, ctx := lostSessionOn(t, 0, 18, 17, 18)
	m, err := Open(ctx, c, Target{FilesystemID: 7, Address: "v2:192.0.2.1:6805/0"})
	if err != nil {
		t.Fatal(err)
	}
	p := mdsNextPeer(t, ctx, peers)
	r := setattrRequest(setattrFscryptFile)
	r.FscryptFile = []byte{9}
	flush := reconnectTestCapFlushes()[0]
	state := ReconnectState{Resubmit: []*RequestCall{lostSetattr(lost, 7, r)}, PendingCapFlushes: []ReconnectCapFlush{flush}}
	done := clienttest.Go(func() ([]*RequestCall, error) {
		_, calls, err := m.ReconnectSession(ctx, lost, state, SessionOptions{RenewInterval: time.Hour})
		return calls, err
	})
	sent := p.next(t)
	req, err := mdsproto.DecodeClientRequest(sent, 0)
	if err != nil || sent.Transaction != 7 || req.Retry != 1 || req.Args != r.Args || !bytes.Equal(req.FscryptFile, r.FscryptFile) {
		t.Fatal("resend", req, err)
	}
	sent = p.next(t)
	caps, err := mdsproto.DecodeCaps(sent, 0)
	if err != nil || sent.Transaction != flush.FlushTID || !bytes.Equal(caps.FscryptAuth, flush.Caps.FscryptAuth) || !bytes.Equal(caps.FscryptFile, flush.Caps.FscryptFile) {
		t.Fatal("flush", caps, err)
	}
	if sent = p.next(t); sent.Type != ceph.ClientReconnectMessage {
		t.Fatal("reconnect", sent.Type)
	}
	p.send(t, sessionMessage(cephmds.SessionOpen, 0, nil, 0, false, clienttest.Profile(18)))
	got := <-done
	if got.Err != nil || len(got.Value) != 1 {
		t.Fatal(got)
	}
	p.send(t, cephfsReply(r.Op, 7, 0, true, nil))
	if _, err := got.Value[0].WaitSafe(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestForwardedSetattrChecksTheDestination uses synthetic peers. The rank that
// forwards the request reads fscrypt fields and the destination does not, as
// while an upgrade is under way. A refusal leaves the call to be resubmitted.
func TestForwardedSetattrChecksTheDestination(t *testing.T) {
	c, peers, ctx := cephfsCluster(t, 18, func(p *mdsTestPeer, dial int) {
		if dial > 1 {
			p.rank = 1
		}
		if dial == 2 {
			p.serverFeatures = clienttest.Profile(17).Supported
		}
	}, nil)
	source, p0 := openForwardBindingSession(t, c, peers, ctx, 7, 0, "17")
	destination, p1 := openForwardBindingSession(t, c, peers, ctx, 7, 1, "0")
	var refused []*RequestCall
	for _, mask := range []uint32{setattrMode | setattrFscryptAuth, setattrMode | setattrFscryptFile} {
		call, err := source.Submit(ctx, setattrRequest(mask))
		if err != nil {
			t.Fatal(err)
		}
		p0.next(t)
		f := wire.Encoder{}
		f.U32(1) // destination rank
		f.U32(1) // forward count
		f.U8(1)
		p0.send(t, message.Message{Type: ceph.ClientRequestForwardMessage, Version: 1, CompatVersion: 1, Transaction: call.Transaction(), Front: f.Data})
		var forwarded *RequestForwardedError
		if _, err := call.Wait(ctx); !errors.As(err, &forwarded) {
			t.Fatal("source did not forward the call", err)
		}
		if resent, err := destination.ResubmitForwarded(ctx, call); resent != nil || !errors.Is(err, ceph.ErrRelease) {
			t.Fatalf("forwarded setattr with mask %#x: %v %v", mask, resent, err)
		}
		refused = append(refused, call)
	}
	ordinary, err := destination.Submit(ctx, setattrRequest(setattrMode))
	if err != nil {
		t.Fatal(err)
	}
	if sent := p1.next(t); sent.Transaction != ordinary.Transaction() {
		t.Fatal("ordinary setattr", sent.Transaction)
	}

	p1.send(t, mdsSessionReply(cephmds.SessionClose, 0))
	mdsWaitState(t, destination, SessionClosed)
	if err := destination.conn.Close(); err != nil {
		t.Fatal(err)
	}
	replacement, p2 := openForwardBindingSession(t, c, peers, ctx, 7, 1, "0")
	for _, call := range refused {
		if _, err := replacement.ResubmitForwarded(ctx, call); err != nil {
			t.Fatal(err)
		}
		if sent := p2.next(t); sent.Transaction != call.Transaction() {
			t.Fatal("forwarded TID", sent.Transaction)
		}
	}
}
