package mds

import (
	"context"
	"errors"
	"net"
	"runtime"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Leave the writer unstarted to measure submission through enqueue without
// framing. Each sample owns its pipe and queue. The synthetic resolver below
// can detach that queue to isolate bytes reachable from a retained handle.
func payloadSession(limit uint32) (*Session, func()) {
	local, remote := net.Pipe()
	writer := messenger.New(&messenger.Transport{Conn: local}, messenger.Config{})
	c := &clientRef{options: &control.Options{EnableCephFS: true, MaxFrameSize: limit}, core: &client.Core{Ctx: context.Background(), Calls: make(chan struct{}, 1)}}
	s := &Session{conn: &Connection{client: c, session: writer}, state: SessionOpen, open: SessionOpenInfo{SupportedFeatures: allMDSCephFSFeatures}}
	return s, func() {
		writer.Fail(messenger.ErrClosed)
		writer.Wait()
		_ = remote.Close()
		s.conn.session = nil
	}
}

// BenchmarkMetadataPayloads includes session setup and disposal for requests,
// and only the named codec and result copies for capability and reply samples.
// Replay covers selection and re-enqueue of one outstanding unsafe request.
func BenchmarkMetadataPayloads(b *testing.B) {
	const limit = 16 << 20
	for name, size := range map[string]int{"4KiB": 4096, "4MiB": 4 << 20} {
		data := make([]byte, size)
		req := Request{Op: cephmds.OpSetxattr, Data: data, Path2: cephmds.FilePath{Path: "user.data"}}
		for phase, maxFrame := range map[string]uint32{"submit": limit, "reject": 1024} {
			b.Run(phase+"/"+name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					s, stop := payloadSession(maxFrame)
					_, err := s.Submit(b.Context(), req)
					stop()
					if (maxFrame == limit && err != nil) || (maxFrame != limit && !errors.Is(err, messenger.ErrLimitExceeded)) {
						b.Fatal("unexpected submission outcome", err)
					}
				}
			})
		}
		b.Run("replay/"+name, func(b *testing.B) {
			lost := &Session{state: SessionLost}
			chosen := []*RequestCall{{session: lost, transaction: 7, request: req, resolved: true, first: &Reply{}, err: &messenger.OutcomeUnknownError{Cause: messenger.ErrClosed}}}
			b.ReportAllocs()
			for b.Loop() {
				resends, err := resubmissions(lost, chosen)
				if err != nil {
					b.Fatal(err)
				}
				s, stop := payloadSession(limit)
				s.state = SessionOpening
				s.conn.client.core.Calls <- struct{}{}
				r := resends[0]
				_, err = s.submit(b.Context(), r.request, allMDSCephFSFeatures, submission{transaction: r.transaction, reconnect: true, oldest: r.transaction})
				stop()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("caps/"+name, func(b *testing.B) {
			caps := cephmds.Caps{Op: cephmds.CapOpFlush, Xattrs: data}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := encodeMDSCaps(caps, 1, limit); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("reply-and-wait/"+name, func(b *testing.B) {
			msg, err := mdsproto.EncodeClientReply(cephmds.ClientReply{ReplyHead: cephmds.ReplyHead{Op: req.Op, Safe: true}, Trace: data[:size/2], Extra: data[size/2:]}, 1, limit)
			if err != nil {
				b.Fatal(err)
			}
			s, stop := payloadSession(limit)
			defer stop()
			s.requests = make(map[uint64]*RequestCall)
			b.ReportAllocs()
			for b.Loop() {
				call := &RequestCall{session: s, op: req.Op, transaction: 1}
				s.requests[1] = call
				s.conn.client.core.Calls <- struct{}{}
				s.mu.Lock()
				err := s.dispatchReplyLocked(msg, time.Time{})
				s.mu.Unlock()
				if err != nil {
					b.Fatal(err)
				}
				if _, err := call.WaitSafe(b.Context()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestMetadataPayloadRetention(t *testing.T) {
	// Report process-wide deltas for isolated runs. Background allocations
	// vary, so test references directly instead of asserting heap thresholds.
	live := func() int64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	s, stop := payloadSession(16 << 20)
	base := live()
	call, err := s.Submit(t.Context(), Request{Op: cephmds.OpSetxattr, Data: make([]byte, 4<<20)})
	if err != nil {
		stop()
		t.Fatal(err)
	}
	queued := live() - base
	stop()
	dispatch := func(safe bool) {
		msg := cephfsReply(call.op, call.transaction, 0, safe, nil)
		s.mu.Lock()
		err := s.dispatchReplyLocked(msg, time.Time{})
		s.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}
	dispatch(false)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := call.WaitSafe(ctx); !errors.Is(err, context.Canceled) || len(call.request.Data) != 4<<20 {
		t.Fatal("local wait discarded replay data", err)
	}
	unsafeBytes := live() - base
	dispatch(true)
	safeBytes := live() - base
	t.Logf("live heap delta in bytes: queued %d, unsafe after canceled wait %d, safe %d", queued, unsafeBytes, safeBytes)
	if call.request.Data != nil {
		t.Fatal("safe handle retained request data")
	}
	runtime.KeepAlive(call)
}

func TestMetadataPayloadOwnership(t *testing.T) {
	_, _, s, peer, ctx := cephfsOpen(t)
	req := Request{Op: cephmds.OpSetxattr, Data: []byte{1, 2, 3}, Path: cephmds.FilePath{Path: "entry"}, Path2: cephmds.FilePath{Path: "user.value"}, GIDs: []uint64{7, 8}, AlternateName: []byte{4}, FscryptAuth: []byte{5}, FscryptFile: []byte{6}, Releases: []cephmds.RequestRelease{{DentryName: "first"}, {DentryName: "second"}}}
	call, err := s.Submit(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	req.Data[0], req.AlternateName[0], req.FscryptAuth[0], req.FscryptFile[0], req.GIDs[0], req.Releases[0].DentryName = 0, 0, 0, 0, 0, "other"
	msg := peer.next(t)
	sent, err := mdsproto.DecodeClientRequest(msg, 0)
	if err != nil || sent.Data[0] != 1 || sent.AlternateName[0] != 4 || sent.FscryptAuth[0] != 5 || sent.FscryptFile[0] != 6 || sent.GIDs[0] != 7 || sent.Releases[0].DentryName != "first" {
		t.Fatal("request followed caller mutation", sent, err)
	}
	if got, want := requestFrameBytes(req), uint64(41+len(msg.Front)+len(msg.Data)); got != want {
		t.Fatalf("request size %d, encoded %d", got, want)
	}
	reply, err := mdsproto.EncodeClientReply(cephmds.ClientReply{ReplyHead: cephmds.ReplyHead{Op: req.Op}, Trace: []byte{8}, Extra: []byte{9}, Snap: []byte{10}}, call.Transaction(), 4096)
	if err != nil {
		t.Fatal(err)
	}
	peer.send(t, reply)
	first, err := call.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first.Trace[0], first.Extra[0], first.SnapTrace[0] = 0, 0, 0
	peer.send(t, cephfsReply(req.Op, call.Transaction(), 0, true, nil))
	if _, err := call.WaitSafe(ctx); err != nil {
		t.Fatal(err)
	}
	again, err := call.Wait(ctx)
	if err != nil || again.Trace[0] != 8 || again.Extra[0] != 9 || again.SnapTrace[0] != 10 {
		t.Fatal("waiter mutation changed the retained reply", again, err)
	}
}

func TestMetadataPayloadFrameLimit(t *testing.T) {
	r := Request{Op: cephmds.OpSetxattr, Data: make([]byte, 4096)}
	limit := uint32(requestFrameBytes(r))
	s, stop := payloadSession(limit - 1)
	defer stop()
	if _, err := s.Submit(t.Context(), r); !errors.Is(err, messenger.ErrLimitExceeded) || s.conn.client.mdsConns().next.Load() != 0 {
		t.Fatal("oversize request consumed a TID or returned the wrong error", err)
	}
	s.conn.client.options.MaxFrameSize = limit
	if _, err := s.Submit(t.Context(), r); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataPayloadAfterLoss(t *testing.T) {
	c, _, s, peer, ctx := cephfsOpen(t)
	data := []byte{1, 2, 3}
	call, err := s.Submit(ctx, Request{Op: cephmds.OpSetxattr, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 0
	peer.next(t)
	peer.send(t, cephfsReply(call.op, call.Transaction(), 0, false, nil))
	if _, err := call.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	var unknown *messenger.OutcomeUnknownError
	if _, err := call.WaitSafe(ctx); !errors.As(err, &unknown) {
		t.Fatal("shutdown lost uncertain outcome", err)
	}
	resends, err := resubmissions(s, []*RequestCall{call})
	if err != nil {
		t.Fatal(err)
	}
	r := resends[0]
	if r.transaction != call.Transaction() || r.request.Retry != 1 || r.request.Flags&cephmds.RequestFlagReplay == 0 || r.request.Data[0] != 1 {
		t.Fatal("lost replay identity or original data")
	}
}
