package osd

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func monOSDMapsTestBatch(t *testing.T, ctx context.Context, stream *MapStream, payload message.Message) MapBatch {
	t.Helper()
	batch, err := stream.Next(ctx)
	if err != nil || batch.FSID.String() != "01000000-0000-0000-0000-000000000000" || batch.Version != payload.Version || batch.CompatVersion != payload.CompatVersion || !bytes.Equal(batch.RawFront, payload.Front) {
		t.Fatal("MON OSD map lost its raw envelope or FIFO order", batch, err)
	}
	return batch
}

func monOSDMapsTestTerminal(t *testing.T, ctx context.Context, stream *MapStream, want error) {
	t.Helper()
	for range 2 {
		batch, err := stream.Next(ctx)
		if !errors.Is(err, want) || len(batch.RawFront) != 0 {
			t.Fatal("MON OSD map terminal changed or returned rejected data", batch, err, want)
		}
	}
}

func TestMonOSDMapWatchRawFIFOOwnershipAndLocalCancellation(t *testing.T) {
	c, ctx, peers := monOSDMapsTestFixture(t)
	p := monOSDMapsTestNextPeer(t, ctx, peers)
	stream, err := WatchMaps(ctx, c, MapOptions{StartEpoch: 5})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	p.subscription(t, ctx, 5)
	if refOf(c).options.EnableOSD {
		t.Fatal("MON-only map fixture unexpectedly requested OSD service tickets")
	}
	if _, err := WatchMaps(ctx, c, MapOptions{}); !errors.Is(err, ErrMapWatchActive) {
		t.Fatal("a second MON map receiver was admitted", err)
	}
	first := osdMapsMessage(1, [16]byte{1}, []cephmaps.OSDBlob{{Epoch: 5, Data: []byte{0, 255, 7}}}, []cephmaps.OSDBlob{{Epoch: 6, Data: []byte{8}}})
	second := osdMapsMessage(4, [16]byte{1}, []cephmaps.OSDBlob{{Epoch: 7, Data: []byte{9}}}, []cephmaps.OSDBlob{{Epoch: 8, Data: []byte{10}}})
	p.send(t, ctx, first)
	p.send(t, ctx, second)
	monOSDMapsTestBarrier(t, ctx, c)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := stream.Next(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled Next ignored its local context", err)
	}
	batch := monOSDMapsTestBatch(t, ctx, stream, first)
	if len(batch.IncrementalMaps) != 1 || len(batch.FullMaps) != 1 || batch.IncrementalMaps[0].Epoch != 5 || batch.FullMaps[0].Epoch != 6 {
		t.Fatal("full and incremental containers were merged or lost", batch)
	}
	batch.RawFront[0], batch.IncrementalMaps[0].Data[0] = 77, 88
	batch = monOSDMapsTestBatch(t, ctx, stream, second)
	if batch.OldestMap != 3 || batch.NewestMap != 99 || !bytes.Equal(batch.IncrementalMaps[0].Data, []byte{9}) {
		t.Fatal("later map changed through an earlier returned batch", batch)
	}
	if c.Snapshot().Manager.Ready {
		t.Fatal("MON map watch opened an unrelated MGR connection")
	}
	monOSDMapsTestBarrier(t, ctx, c)
	// Pass the actual decoder input directly so a retained slice is observable.
	source := osdMapsMessage(1, [16]byte{1}, []cephmaps.OSDBlob{{Epoch: 10, Data: []byte{3}}}, []cephmaps.OSDBlob{{Epoch: 11, Data: []byte{4}}})
	ref := refOf(c)
	ref.core.Mu.Lock()
	session := stream.source
	ref.core.Mu.Unlock()
	if err := ref.handleMonOSDMap(session, source); err != nil {
		t.Fatal(err)
	}
	owned, err := stream.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkMapOwnership(t, source, owned)
}

func TestMonOSDMapWatchRecoveryUsesAcceptedBlobCursor(t *testing.T) {
	for _, profile := range []struct {
		start, epoch uint32
		next         uint64
	}{{0, 7, 8}, {11, 11, 12}, {math.MaxUint32, math.MaxUint32, uint64(math.MaxUint32) + 1}, {20, 3, 20}} {
		t.Run("epoch-"+strconv.FormatUint(uint64(profile.start), 10), func(t *testing.T) {
			c, ctx, peers := monOSDMapsTestFixture(t)
			first := monOSDMapsTestNextPeer(t, ctx, peers)
			stream, err := WatchMaps(ctx, c, MapOptions{StartEpoch: profile.start})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(stream)
			first.subscription(t, ctx, uint64(profile.start))
			accepted := osdMapsMessage(1, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: profile.epoch, Data: []byte{255}}})
			empty := osdMapsMessage(4, [16]byte{1}, nil, nil) // NewestMap=99 alone is not a resume cursor.
			first.send(t, ctx, accepted)
			first.send(t, ctx, empty)
			monOSDMapsTestBarrier(t, ctx, c)
			client.Of(c).Mu.Lock()
			previous := client.Of(c).Mon
			client.Of(c).Mu.Unlock()
			_ = first.conn.Close()
			second := monOSDMapsTestNextPeer(t, ctx, peers)
			second.subscription(t, ctx, profile.next) // queued, not consumed; never below StartEpoch.
			if err := refOf(c).handleMonOSDMap(previous, message.Message{Type: ceph.OSDMapMessage, Version: 1, CompatVersion: 1, Front: []byte{0}}); err != nil {
				t.Fatal("retired MON map source was decoded", err)
			}
			monOSDMapsTestBatch(t, ctx, stream, accepted)
			monOSDMapsTestBatch(t, ctx, stream, empty)
			// The stream preserves whole publications, including an overlapping
			// epoch from the replacement; it does not silently filter map blobs.
			second.send(t, ctx, accepted)
			monOSDMapsTestBarrier(t, ctx, c)
			monOSDMapsTestBatch(t, ctx, stream, accepted)
		})
	}
}

func TestMonOSDMapWatchEmptyPublicationDoesNotAdvanceInitialCursor(t *testing.T) {
	c, ctx, peers := monOSDMapsTestFixture(t)
	first := monOSDMapsTestNextPeer(t, ctx, peers)
	stream, err := WatchMaps(ctx, c, MapOptions{StartEpoch: 17})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	first.subscription(t, ctx, 17)
	empty := osdMapsMessage(4, [16]byte{1}, nil, nil)
	first.send(t, ctx, empty)
	monOSDMapsTestBarrier(t, ctx, c)
	_ = first.conn.Close()
	second := monOSDMapsTestNextPeer(t, ctx, peers)
	second.subscription(t, ctx, 17)
	monOSDMapsTestBatch(t, ctx, stream, empty)
}

func TestMonOSDMapWatchOverflowDrainsFIFOAndPreservesSharedCommands(t *testing.T) {
	for _, profile := range []struct {
		name     string
		limit    uint32
		accepted uint32
		blobSize int
	}{{"bytes", 1024, 1, 32}, {"batch-count", 1 << 20, 64, 32}, {"oversized-batch", 1024, 1, 2048}} {
		t.Run(profile.name, func(t *testing.T) {
			c, ctx, peers := monOSDMapsTestFixture(t)
			p := monOSDMapsTestNextPeer(t, ctx, peers)
			stream, err := WatchMaps(ctx, c, MapOptions{MaxBufferedBytes: profile.limit})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(stream)
			p.subscription(t, ctx, 0)
			for i := uint32(1); i <= profile.accepted+1; i++ {
				p.send(t, ctx, osdMapsMessage(1, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: i, Data: bytes.Repeat([]byte{byte(i)}, profile.blobSize)}}))
			}
			monOSDMapsTestBarrier(t, ctx, c)
			for i := uint32(1); i <= profile.accepted; i++ {
				monOSDMapsTestBatch(t, ctx, stream, osdMapsMessage(1, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: i, Data: bytes.Repeat([]byte{byte(i)}, profile.blobSize)}}))
			}
			monOSDMapsTestTerminal(t, ctx, stream, ErrMapWatchOverflow)
			_ = stream.Close()
			monOSDMapsTestTerminal(t, ctx, stream, ErrMapWatchOverflow)
			replacement, err := WatchMaps(ctx, c, MapOptions{})
			if err != nil {
				t.Fatal("overflow did not release the map watch slot", err)
			}
			defer cleanuptest.Close(replacement)
			p.subscription(t, ctx, 0)
			monOSDMapsTestBarrier(t, ctx, c)
		})
	}
}

func TestMonOSDMapWatchMalformedFailsStartedCommandWithoutReplay(t *testing.T) {
	for _, damage := range []string{"truncated", "foreign-fsid", "unexpected-data"} {
		t.Run(damage, func(t *testing.T) {
			c, ctx, peers := monOSDMapsTestFixture(t)
			p := monOSDMapsTestNextPeer(t, ctx, peers)
			stream, err := WatchMaps(ctx, c, MapOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(stream)
			p.subscription(t, ctx, 0)
			accepted := osdMapsMessage(1, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: 5, Data: []byte{9}}})
			p.send(t, ctx, accepted)
			monOSDMapsTestBarrier(t, ctx, c)
			client.Of(c).Mu.Lock()
			source := client.Of(c).Mon
			client.Of(c).Mu.Unlock()
			result := make(chan error, 1)
			go func() {
				_, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"hold mutation"}`)})
				result <- err
			}()
			for {
				select {
				case m := <-p.commands:
					if strings.Contains(string(m.Front), "hold mutation") {
						goto started
					}
				case <-ctx.Done():
					t.Fatal("held command did not reach the MON peer", ctx.Err())
				}
			}
		started:
			bad := osdMapsMessage(4, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: 6, Data: []byte{8}}})
			switch damage {
			case "truncated":
				bad.Front = bad.Front[:len(bad.Front)-1]
			case "foreign-fsid":
				bad.Front[0] = 2
			case "unexpected-data":
				bad.Data = []byte{7}
			}
			p.send(t, ctx, bad)
			err = osdMapsAwaitResult(t, ctx, result)
			var unknown *messenger.OutcomeUnknownError
			if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) {
				t.Fatal("malformed MON map lost started-command uncertainty", err)
			}
			if err := c.WaitMonReady(ctx); err != nil {
				t.Fatal("shared MON did not recover after malformed map", err)
			}
			replacement := monOSDMapsTestNextPeer(t, ctx, peers)
			monOSDMapsTestBarrier(t, ctx, c)
			monOSDMapsTestBatch(t, ctx, stream, accepted)
			cause := source.Err()
			if !errors.Is(cause, message.ErrFrame) {
				t.Fatal("session did not arbitrate malformed-map failure", cause)
			}
			_ = stream.Close()
			for range 2 {
				if _, err := stream.Next(ctx); err != cause {
					t.Fatal("watch close replaced the winning session error", err, cause)
				}
			}
			for {
				select {
				case m := <-replacement.commands:
					if strings.Contains(string(m.Front), "hold mutation") {
						t.Fatal("MON recovery replayed an uncertain command")
					}
				default:
					return
				}
			}
		})
	}
}

func TestMonOSDMapWatchConcurrentNextTransfersEachBatchOnce(t *testing.T) {
	c, ctx, peers := monOSDMapsTestFixture(t)
	p := monOSDMapsTestNextPeer(t, ctx, peers)
	stream, err := WatchMaps(ctx, c, MapOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	p.subscription(t, ctx, 0)
	type result struct {
		batch MapBatch
		err   error
	}
	results := make(chan result, 8)
	for range 8 {
		go func() { batch, err := stream.Next(ctx); results <- result{batch, err} }()
	}
	for epoch := uint32(1); epoch <= 8; epoch++ {
		p.send(t, ctx, osdMapsMessage(1, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: epoch, Data: []byte{byte(epoch)}}}))
	}
	seen := make(map[uint32]bool)
	for range 8 {
		select {
		case got := <-results:
			if got.err != nil || len(got.batch.FullMaps) != 1 {
				t.Fatal("concurrent Next did not receive one map", got.batch, got.err)
			}
			blob := got.batch.FullMaps[0]
			if seen[blob.Epoch] || blob.Epoch < 1 || blob.Epoch > 8 || !bytes.Equal(blob.Data, []byte{byte(blob.Epoch)}) {
				t.Fatal("concurrent Next duplicated or changed a batch", blob)
			}
			seen[blob.Epoch] = true
		case <-ctx.Done():
			t.Fatal("concurrent MON map Next remained blocked", ctx.Err())
		}
	}
}

func TestMonOSDMapWatchCloseAndLifetimeDrainAcceptedFIFO(t *testing.T) {
	for _, closer := range []string{"watch", "lifetime", "client"} {
		t.Run(closer, func(t *testing.T) {
			c, ctx, peers := monOSDMapsTestFixture(t)
			p := monOSDMapsTestNextPeer(t, ctx, peers)
			lifetime, cancel := context.WithCancel(ctx)
			defer cancel()
			stream, err := WatchMaps(lifetime, c, MapOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(stream)
			p.subscription(t, ctx, 0)
			accepted := osdMapsMessage(1, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: 7, Data: []byte{5}}})
			p.send(t, ctx, accepted)
			monOSDMapsTestBarrier(t, ctx, c)
			want := ErrMapStreamClosed
			switch closer {
			case "watch":
				_ = stream.Close()
			case "lifetime":
				cancel()
				want = context.Canceled
			case "client":
				_ = c.Close()
				want = messenger.ErrClosed
			}
			select {
			case <-stream.done:
			case <-ctx.Done():
				t.Fatal("MON map worker was not joined on termination", ctx.Err())
			}
			monOSDMapsTestBatch(t, ctx, stream, accepted)
			monOSDMapsTestTerminal(t, ctx, stream, want)
			if closer != "client" {
				monOSDMapsTestBarrier(t, ctx, c)
				replacement, err := WatchMaps(ctx, c, MapOptions{})
				if err != nil {
					t.Fatal("terminated watch did not release its slot", err)
				}
				defer cleanuptest.Close(replacement)
				p.subscription(t, ctx, 0)
			}
		})
	}
}

func TestMonOSDMapWatchIgnoresUnadmittedAndUnregisteredSources(t *testing.T) {
	c, ctx, peers := monOSDMapsTestFixture(t)
	p := monOSDMapsTestNextPeer(t, ctx, peers)
	stream, err := WatchMaps(ctx, c, MapOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	p.subscription(t, ctx, 0)
	client.Of(c).Mu.Lock()
	source := client.Of(c).Mon
	client.Of(c).Mu.Unlock()
	bad := message.Message{Type: ceph.OSDMapMessage, Version: 1, CompatVersion: 1, Front: []byte{0}}
	if err := refOf(c).handleMonOSDMap(new(messenger.Session), bad); err != nil {
		t.Fatal("unregistered source decoded an OSD map", err)
	}
	isolated := &clientRef{options: refOf(c).options, core: &client.Core{Mon: source}}
	isolated.osdMaps().watch = &MapStream{client: isolated, source: source, cancel: func() {}}
	if err := isolated.handleMonOSDMap(source, bad); err != nil {
		t.Fatal("unadmitted MON decoded an OSD map", err)
	}
	isolated.core.MonReady = true
	isolated.osdMaps().watch.source = new(messenger.Session)
	if err := isolated.handleMonOSDMap(source, bad); err != nil {
		t.Fatal("watch registered to another session decoded an OSD map", err)
	}
	monOSDMapsTestBarrier(t, ctx, c)
}

func TestMonOSDMapWatchFirstFatalCauseSurvivesDelayedCleanup(t *testing.T) {
	for _, late := range []string{"malformed", "overflow", "watch-close", "client-close", "lifetime-cancel", "auth-rejection"} {
		t.Run(late, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			base, clientCancel := context.WithCancel(context.Background())
			conn, peer := net.Pipe()
			release := make(chan struct{})
			held := &clienttest.CleanupConn{Conn: conn, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
			var releaseOnce sync.Once
			finish := func() { releaseOnce.Do(func() { close(release) }) }
			c := &clientRef{options: &control.Options{MaxFrameSize: 64 << 10}, core: &client.Core{Ctx: base, Cancel: clientCancel, Changed: make(chan struct{}), FSID: [16]byte{1}, Sessions: make(map[*messenger.Session]struct{})}}
			watchBase, watchCancel := context.WithCancel(base)
			gate := &clienttest.LoopGate{Context: watchBase, Entered: make(chan struct{}), Release: make(chan struct{})}
			gate.Armed.Store(true)
			stream := &MapStream{client: c, ctx: gate, cancel: watchCancel, done: make(chan struct{}), limit: 1024}
			var source *messenger.Session
			source = messenger.New(&messenger.Transport{Conn: held}, messenger.Config{OnClose: func(err error) { c.stopOSDMapForFailedSession(source, err) }})
			c.core.Mon, c.core.MonReady, c.osdMaps().watch = source, true, stream
			stream.source, stream.observed = source, source
			c.core.Sessions[source] = struct{}{}
			c.core.WG.Add(2)
			go func() { source.Wait(); c.core.WG.Done() }()
			go stream.run()
			t.Cleanup(func() { gate.Unblock(); finish(); c.core.Close(); _ = peer.Close(); watchCancel() })
			clienttest.AwaitCleanup(t, ctx, gate.Entered)
			accepted := osdMapsMessage(1, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: 5, Data: []byte{9}}})
			if err := c.handleMonOSDMap(source, accepted); err != nil {
				t.Fatal(err)
			}
			cause := &net.OpError{Op: "read", Net: "tcp", Err: transport.ErrCRC}
			go source.Fail(cause)
			clienttest.AwaitCleanup(t, ctx, held.Closing)
			closed := make(chan error, 1)
			switch late {
			case "watch-close":
				go func() { closed <- stream.Close() }()
			case "client-close":
				go func() { c.core.Close(); closed <- nil }()
			case "lifetime-cancel":
				// The watch lifetime is independent of the live Next context.
				// Neither the paused worker nor onClose can publish the earlier
				// fatal cause before this cancellation reaches stop.
				watchCancel()
			case "auth-rejection":
				rejection := &ceph.AuthenticationError{Code: -13}
				c.core.RejectAuthentication(rejection)
				c.core.Mu.Lock()
				refused := c.core.AuthErr == rejection && !c.core.MonReady
				c.core.Mu.Unlock()
				if !refused {
					t.Fatal("preserving the map cause suppressed client authentication refusal")
				}
			default:
				payload := osdMapsMessage(4, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: 6, Data: []byte{8}}})
				if late == "malformed" {
					payload.Front = payload.Front[:len(payload.Front)-1]
				}
				err := c.handleMonOSDMap(source, payload)
				if late == "malformed" {
					if err != nil && !errors.Is(err, message.ErrFrame) {
						t.Fatal("late callback returned an unrelated error", err)
					}
					if err != nil {
						source.Fail(err) // Its already published fatal cause must win.
					}
				} else if err != nil {
					t.Fatal("watch-only overflow failed the shared session", err)
				}
			}
			gate.Unblock()
			monOSDMapsTestBatch(t, ctx, stream, accepted)
			if _, err := stream.Next(ctx); err != cause {
				t.Fatal("late callback/close/cancellation replaced the session's first fatal cause", err, cause)
			}
			select {
			case <-held.Cleaned:
				t.Fatal("fatal cause required connection cleanup to finish")
			default:
			}
			finish()
			source.Wait()
			if late == "watch-close" || late == "client-close" {
				select {
				case err := <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("close did not join released cleanup", ctx.Err())
				}
			}
			if _, err := stream.Next(ctx); err != cause {
				t.Fatal("onClose replaced the first fatal cause", err, cause)
			}
		})
	}
}

func TestMapWatchRejectsFailedAuthentication(t *testing.T) {
	c, ctx, _ := monOSDMapsTestFixture(t)
	refusal := &ceph.AuthenticationError{Code: -13}
	client.Of(c).RejectAuthentication(refusal)
	stream, err := WatchMaps(ctx, c, MapOptions{})
	if stream != nil {
		_ = stream.Close()
		t.Fatal("registered a watch after authentication failure")
	}
	if err != refusal {
		t.Fatal("lost authentication failure", err)
	}
}
