package control

import (
	"context"
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func TestPoolOpSelfManagedAndPoolSnapshots(t *testing.T) {
	fsid := [16]byte{1, 2, 3}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := mockOptions(t, 20, fsid)
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	created, err := c.PoolOp(ctx, PoolOpRequest{Pool: 4, Op: SelfManagedSnapshotCreate})
	if err != nil {
		t.Fatal(err)
	}
	id, err := created.SnapshotID()
	if err != nil || id != 7 || created.Code != 0 || created.Epoch != 5 {
		t.Fatalf("self-managed create %+v %d %v", created, id, err)
	}
	if removed, err := c.PoolOp(ctx, PoolOpRequest{Pool: 4, Op: SelfManagedSnapshotRemove, Snapshot: 7}); err != nil || len(removed.Data) != 0 {
		t.Fatal("self-managed remove", removed, err)
	}
	if _, err := removedID(c, ctx); err == nil {
		t.Fatal("a reply without data decoded as a snapshot id")
	}
	if r, err := c.PoolOp(ctx, PoolOpRequest{Pool: 4, Op: PoolSnapshotCreate, Name: "snap-é"}); err != nil || r.Code != 0 {
		t.Fatal("pool snapshot create", r, err)
	}
	var server *PoolOpError
	r, err := c.PoolOp(ctx, PoolOpRequest{Pool: 4, Op: PoolSnapshotRemove, Name: "deny"})
	if !errors.As(err, &server) || server.Code != -1 || r.Code != -1 || r.Epoch != 5 {
		t.Fatal("known server refusal not preserved", r, err)
	}
}

func removedID(c *Client, ctx context.Context) (uint64, error) {
	r, err := c.PoolOp(ctx, PoolOpRequest{Pool: 4, Op: SelfManagedSnapshotRemove, Snapshot: 9})
	if err != nil {
		return 0, err
	}
	return r.SnapshotID()
}

func TestPoolOpWireAndRefusalsAndUnknownOutcome(t *testing.T) {
	fsid := [16]byte{1, 2, 3}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := mockOptions(t, 20, fsid)
	var requests atomic.Int32
	started := make(chan struct{}, 1)
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		local, remote := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, remote, clienttest.Peer{Role: 1, FSID: fsid, Release: 20, Action: func(m message.Message) clienttest.Action {
			if m.Type == ceph.PoolOpMessage && requests.Add(1) == 1 {
				started <- struct{}{}
			}
			return clienttest.ControlScript(m)
		}})
		return local, nil
	}
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	for name, request := range map[string]PoolOpRequest{
		"unknown op":            {Pool: 1, Op: 0x01},
		"name on pool deletion": {Pool: 1, Op: PoolDelete, Name: "delete"},
		"id on pool deletion":   {Pool: 1, Op: PoolDelete, Snapshot: 1},
		"oversized deleted id":  {Pool: 1 << 31, Op: PoolDelete},
		"snapshot without name": {Pool: 1, Op: PoolSnapshotCreate},
		"nul in name":           {Pool: 1, Op: PoolSnapshotCreate, Name: "a\x00b"},
		"oversized name":        {Pool: 1, Op: PoolSnapshotRemove, Name: strings.Repeat("x", MaxPoolSnapshotName+1)},
		"name on unmanaged":     {Pool: 1, Op: SelfManagedSnapshotCreate, Name: "x"},
		"id on create":          {Pool: 1, Op: SelfManagedSnapshotCreate, Snapshot: 3},
		"remove without id":     {Pool: 1, Op: SelfManagedSnapshotRemove},
		"remove snapdir":        {Pool: 1, Op: SelfManagedSnapshotRemove, Snapshot: ^uint64(0)},
		"id on pool snapshot":   {Pool: 1, Op: PoolSnapshotCreate, Name: "x", Snapshot: 1},
		"oversized pool id":     {Pool: 1 << 31, Op: SelfManagedSnapshotCreate},
	} {
		if _, err := c.PoolOp(ctx, request); !errors.Is(err, osd.ErrRequest) {
			t.Fatal("invalid pool op accepted", name, err)
		}
	}
	// "block" is never answered: the cancelled wait is an unknown outcome and
	// nothing is replayed.
	waitCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := c.PoolOp(waitCtx, PoolOpRequest{Pool: 1, Op: PoolSnapshotCreate, Name: "block"})
		done <- err
	}()
	select {
	case <-started:
		stop()
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	err = <-done
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatal("unanswered pool op is not an unknown outcome", err)
	}
	if _, err := c.PoolOp(ctx, PoolOpRequest{Pool: 1, Op: SelfManagedSnapshotCreate}); err != nil {
		t.Fatal("the session did not survive a cancelled pool op", err)
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal("pool operation barrier", err)
	}
	if got := requests.Load(); got != 2 {
		t.Fatal("expected one blocked and one follow-up pool operation, got", got)
	}
}

// A deletion carries only the numeric ID, and the signed code and the epoch of
// its reply reach the caller unchanged.
func TestPoolDeleteTargetsTheIDAndPreservesTheReply(t *testing.T) {
	fsid := [16]byte{1, 2, 3}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := mockOptions(t, 20, fsid)
	type received struct {
		request cephmon.MonPoolOp
		err     error
	}
	var last atomic.Pointer[received] // stored before the peer replies
	var code atomic.Int32
	options.DialContext = func(context.Context, string, string) (net.Conn, error) {
		local, remote := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, remote, clienttest.Peer{Role: 1, FSID: fsid, Release: 20, Action: clienttest.ControlScript,
			Command: func(m message.Message) {
				request, err := mon.DecodeMonPoolOp(m, 1<<16)
				last.Store(&received{request, err})
			},
			Reply: func(m *message.Message) {
				const result, epoch = 18 + 16, 18 + 16 + 4 // after the paxos prefix and the fsid
				binary.LittleEndian.PutUint32(m.Front[result:], uint32(code.Load()))
				binary.LittleEndian.PutUint32(m.Front[epoch:], 0xfffffff0)
			}})
		return local, nil
	}
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	for _, want := range []int32{0, -1, -16} {
		code.Store(want)
		result, err := c.PoolOp(ctx, PoolOpRequest{Pool: 0x01020304, Op: PoolDelete})
		var refused *PoolOpError
		if want == 0 && err != nil || want < 0 && (!errors.As(err, &refused) || refused.Code != want) {
			t.Fatal("pool deletion error for code", want, err)
		}
		if result.Code != want || result.Epoch != 0xfffffff0 || len(result.Data) != 0 {
			t.Fatalf("pool deletion result for code %d: %+v", want, result)
		}
		got := last.Swap(nil)
		if got == nil {
			t.Fatal("no pool deletion reached the peer for code", want)
		}
		if got.err != nil {
			t.Fatal("pool deletion wire", got.err)
		}
		if request := got.request; request.Pool != 0x01020304 || request.Op != 0x02 || request.Name != "" || request.SnapID != 0 || request.FSID != fsid {
			t.Fatalf("pool deletion request %+v", request)
		}
	}
}

// A deletion without a reply has an unknown outcome, whether the caller stops
// waiting or the session ends. No session sends it again.
func TestPoolDeleteWithoutReplyIsUnknownAndNotReplayed(t *testing.T) {
	for name, sessionEnds := range map[string]bool{"wait cancelled": false, "session lost": true} {
		t.Run(name, func(t *testing.T) {
			fsid := [16]byte{1, 2, 3}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			options := mockOptions(t, 20, fsid)
			var deletions, dials atomic.Int32
			received := make(chan struct{}, 1)
			options.DialContext = func(context.Context, string, string) (net.Conn, error) {
				dials.Add(1)
				local, remote := net.Pipe()
				clienttest.DaemonUntilDisconnect(t, remote, clienttest.Peer{Role: 1, FSID: fsid, Release: 20, Action: func(m message.Message) clienttest.Action {
					if m.Type != ceph.PoolOpMessage {
						return clienttest.ControlScript(m)
					}
					if deletions.Add(1) == 1 {
						received <- struct{}{}
					}
					if sessionEnds {
						_ = remote.Close()
					}
					return clienttest.Ignore
				}})
				return local, nil
			}
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(c)
			before := dials.Load()
			waitCtx, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() {
				_, err := c.PoolOp(waitCtx, PoolOpRequest{Pool: 4, Op: PoolDelete})
				done <- err
			}()
			select {
			case <-received:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if !sessionEnds {
				stop()
			}
			var unknown *messenger.OutcomeUnknownError
			if err := <-done; !errors.As(err, &unknown) {
				t.Fatal("a deletion without a reply is not an unknown outcome", err)
			}
			// The answer to a later command shows that nothing was queued before it.
			if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
				t.Fatal("command after the lost reply", err)
			}
			if recovered := dials.Load() > before; recovered != sessionEnds {
				t.Fatal("new MON session:", recovered)
			}
			if got := deletions.Load(); got != 1 {
				t.Fatal("deletions sent:", got)
			}
		})
	}
}

func TestPoolOpEncodingMatchesSourceDerivedLayout(t *testing.T) {
	m := mon.PoolOp([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, 0x01020304, mon.PoolOpDeleteUnmanagedSnap, 0x1112131415161718, "né")
	want := []byte{0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0} // paxos version, session -1, tid
	want = append(want, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16) // fsid
	want = append(want, 4, 3, 2, 1)                                            // pool
	want = append(want, 0x22, 0, 0, 0)                                         // op
	want = append(want, 0, 0, 0, 0, 0, 0, 0, 0)                                // auid
	want = append(want, 0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11)        // snapid
	want = append(want, 3, 0, 0, 0, 'n', 0xc3, 0xa9)                           // name
	want = append(want, 0, 0, 0)                                               // pad, crush_rule
	if m.Type != 49 || m.Version != 4 || m.CompatVersion != 2 || m.Priority != 127 || string(m.Front) != string(want) {
		t.Fatalf("pool op wire %+v", m)
	}
}
