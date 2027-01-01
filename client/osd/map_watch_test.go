package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type monOSDMapsTestSubscription struct {
	next     uint64
	flags    byte
	hostname string
	all      map[string]uint64
}

type monOSDMapsTestPeer struct {
	conn          net.Conn
	sends         chan clienttest.MapSend
	subscriptions chan monOSDMapsTestSubscription
	commands      chan message.Message
	requests      chan message.Message
	done          chan struct{}
	errors        chan error
}

// The peer observes MMonSubscribe independently of the subscription encoder and uses
// a reference MOSDMap envelope. Authentication
// and framing share the synthetic peer; real Ceph remains the wire oracle.
func (p *monOSDMapsTestPeer) serve(early bool) {
	defer close(p.done)
	defer cleanuptest.Close(p.conn)
	r, w, err := clienttest.Authenticate(p.conn, clienttest.Peer{Role: 1})
	if err != nil {
		p.errors <- err
		return
	}
	type incoming struct {
		frame transport.Frame
		err   error
	}
	// Keep reading ACKs while the sole writer publishes unsolicited admission
	// frames, rather than coupling both net.Pipe directions through the owner.
	frames, abort, drained := make(chan incoming, 16), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(drained)
		for {
			frame, err := r.Read()
			select {
			case frames <- incoming{frame, err}:
			case <-abort:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer func() { close(abort); _ = p.conn.Close(); <-drained }()
	var sequence uint64
	send := func(m message.Message) error {
		sequence++
		m.Sequence, m.Priority = sequence, 127
		return w.Write(transport.MessageFrame(m))
	}
	if early {
		// A recovering candidate has not established cluster/release identity.
		if send(message.Message{Type: 41, Version: 1, CompatVersion: 1, Front: []byte{0}}) != nil {
			return
		}
	}
	// Admit only in response to the actual setup request. An unsolicited
	// MonMap can finish private admission before its queued GetMonMap writes;
	// setup-context release then legitimately drops that unnecessary request.
	admitted := false
	admit := func() error {
		for _, payload := range []message.Message{
			{Type: ceph.MonMapMessage, Version: 1, Front: clienttest.MonMap(20, [16]byte{1})},
			{Type: ceph.MgrMapMessage, Version: 1, Front: clienttest.MgrMap(1, 99, 6800)},
		} {
			if err := send(payload); err != nil {
				return err
			}
		}
		admitted = true
		return nil
	}
	for {
		select {
		case request := <-p.sends:
			err := send(request.Message)
			request.Result <- err
			if err != nil {
				return
			}
		case got := <-frames:
			if got.err != nil {
				return
			}
			if got.frame.Tag != transport.Message {
				continue
			}
			m, err := transport.DecodeMessage(got.frame)
			if err != nil {
				p.errors <- err
				return
			}
			p.requests <- m
			if m.Type == 5 { // Private operations explicitly admit this MON.
				if admit() != nil {
					return
				}
				continue
			}
			if m.Type == 6 { // MMonGetOSDMap: the test supplies a raw reply.
				continue
			}
			if m.Type == ceph.SubscribeMessage {
				d := wire.NewDecoder(m.Front)
				count := d.U32()
				if count > 8 || m.Version != 3 || m.CompatVersion != 1 || m.Transaction != 0 || len(m.Middle) != 0 || len(m.Data) != 0 {
					p.errors <- errors.New("unexpected MON subscription header")
					return
				}
				sub := monOSDMapsTestSubscription{all: make(map[string]uint64)}
				var present bool
				for range count {
					name, next, flags := d.String(), d.U64(), d.U8()
					sub.all[name] = next
					if name == "osdmap" {
						present, sub.next, sub.flags = true, next, flags
					}
				}
				sub.hostname = d.String()
				if err := d.Done(); err != nil {
					p.errors <- err
					return
				}
				if !admitted {
					if _, base := sub.all["monmap"]; !base {
						p.errors <- errors.New("OSD map subscription preceded MON admission request")
						return
					}
					if admit() != nil {
						return
					}
				}
				if present {
					p.subscriptions <- sub
				}
				continue
			}
			if m.Type != ceph.MonCommandMessage {
				p.errors <- errors.New("unexpected MON request outside subscription/command")
				return
			}
			p.commands <- m
			if strings.Contains(string(m.Front), "hold mutation") {
				continue
			}
			e := wire.Encoder{}
			codec.PaxosPrefix(&e, 0)
			e.U32(0)
			e.String("MON map-side status")
			e.U32(0)
			if send(message.Message{Type: ceph.MonCommandReplyMessage, Version: 1, CompatVersion: 1, Transaction: m.Transaction, Front: e.Data, Data: []byte{0, 255, 7}}) != nil {
				return
			}
		}
	}
}

func (p *monOSDMapsTestPeer) send(t *testing.T, ctx context.Context, m message.Message) {
	t.Helper()
	request := clienttest.MapSend{Message: m, Result: make(chan error, 1)}
	select {
	case p.sends <- request:
	case err := <-p.errors:
		t.Fatal("MON OSD map peer failed", err)
	case <-p.done:
		t.Fatal("MON OSD map peer stopped before send")
	case <-ctx.Done():
		t.Fatal("MON OSD map send did not start", ctx.Err())
	}
	select {
	case err := <-request.Result:
		if err != nil {
			t.Fatal("MON OSD map send failed", err)
		}
	case <-ctx.Done():
		t.Fatal("MON OSD map send did not finish", ctx.Err())
	}
}

func (p *monOSDMapsTestPeer) subscription(t *testing.T, ctx context.Context, next uint64) {
	t.Helper()
	select {
	case sub := <-p.subscriptions:
		if sub.next != next || sub.flags != 0 || sub.hostname != "map-test-host" || len(sub.all) != 1 || sub.all["osdmap"] != next {
			t.Fatal("OSD subscription lost its cursor/flags/hostname or added unrelated keys", sub, next)
		}
	case err := <-p.errors:
		t.Fatal("MON OSD map peer failed", err)
	case <-ctx.Done():
		t.Fatal("OSD map subscription not observed", next, ctx.Err())
	}
}

func monOSDMapsTestFixture(t *testing.T, wrap ...func(int, net.Conn) net.Conn) (*control.Client, context.Context, <-chan *monOSDMapsTestPeer) {
	t.Helper()
	return monOSDMapsTestConnections(t, net.Pipe, wrap...)
}

func monOSDMapsTestConnections(t *testing.T, pair func() (net.Conn, net.Conn), wrap ...func(int, net.Conn) net.Conn) (*control.Client, context.Context, <-chan *monOSDMapsTestPeer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	options := controltest.Options(t, 20, [16]byte{1})
	options.Hostname, options.MaxFrameSize, options.MaxInFlight = "map-test-host", 64<<10, 1
	dial := options.DialContext
	peers := make(chan *monOSDMapsTestPeer, 16)
	var mu sync.Mutex
	var all []*monOSDMapsTestPeer
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if !strings.HasSuffix(endpoint, ":3300") {
			return dial(ctx, network, endpoint)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		client, server := pair()
		p := &monOSDMapsTestPeer{conn: server, sends: make(chan clienttest.MapSend), subscriptions: make(chan monOSDMapsTestSubscription, 8), commands: make(chan message.Message, 128), requests: make(chan message.Message, 128), done: make(chan struct{}), errors: make(chan error, 8)}
		mu.Lock()
		index := len(all)
		early := index != 0
		all = append(all, p)
		mu.Unlock()
		for _, wrapConn := range wrap {
			client = wrapConn(index, client)
		}
		peers <- p
		go p.serve(early)
		return client, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		cancel()
		t.Fatal("admit MON OSD map fixture", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = c.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, p := range all {
			_ = p.conn.Close()
			select {
			case <-p.done:
			case <-time.After(time.Second):
				t.Error("MON OSD map peer did not terminate")
			}
		}
	})
	return c, ctx, peers
}

func monOSDMapsTestNextPeer(t *testing.T, ctx context.Context, peers <-chan *monOSDMapsTestPeer) *monOSDMapsTestPeer {
	t.Helper()
	select {
	case p := <-peers:
		return p
	case <-ctx.Done():
		t.Fatal("MON OSD map recovery did not dial a new peer", ctx.Err())
		return nil
	}
}

func monOSDMapsTestBarrier(t *testing.T, ctx context.Context, c *control.Client) {
	t.Helper()
	result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
	if err != nil || result.Code != 0 || result.Message != "MON map-side status" || !bytes.Equal(result.Data, []byte{0, 255, 7}) {
		t.Fatal("MON OSD map handling blocked or changed command output", result, err)
	}
}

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
			if err := refOf(c).handleMonOSDMap(previous, message.Message{Type: 41, Version: 1, CompatVersion: 1, Front: []byte{0}}); err != nil {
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
	bad := message.Message{Type: 41, Version: 1, CompatVersion: 1, Front: []byte{0}}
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

func (p *monOSDMapsTestPeer) nextRequest(t *testing.T, ctx context.Context, typ uint16) message.Message {
	t.Helper()
	var observed []uint16
	for {
		select {
		case payload := <-p.requests:
			observed = append(observed, payload.Type)
			if payload.Type == typ {
				return payload
			}
		case err := <-p.errors:
			t.Fatal("MON OSD map peer failed", err)
		case <-ctx.Done():
			t.Fatal("MON OSD map request was not observed", typ, "received types", observed, ctx.Err())
		}
	}
}

func TestMonOSDMapRequestPrivateIsolationPreservesPartialAndEmptyReplies(t *testing.T) {
	for _, profile := range []string{"latest", "partial-ranges", "empty-ranges"} {
		t.Run(profile, func(t *testing.T) {
			c, ctx, peers := monOSDMapsTestFixture(t)
			primary := monOSDMapsTestNextPeer(t, ctx, peers)
			stream, err := WatchMaps(ctx, c, MapOptions{StartEpoch: 11})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(stream)
			primary.subscription(t, ctx, 11)
			// Admission's MgrMap follows MonMap on the same reader. Wait for
			// that ordinary greeting before comparing the private operation's
			// effect on shared identity and metadata.
			monOSDMapsTestBarrier(t, ctx, c)
			before := c.Snapshot()
			client.Of(c).Mu.Lock()
			main, auth := client.Of(c).Mon, client.Of(c).Auth
			client.Of(c).Mu.Unlock()
			request := MapRequest{}
			if profile != "latest" {
				request = MapRequest{FullFirst: 7, FullLast: 10, IncrementalFirst: 11, IncrementalLast: 20}
			}
			type result struct {
				batch MapBatch
				err   error
			}
			returned := make(chan result, 1)
			go func() { batch, err := RequestMaps(ctx, c, request); returned <- result{batch, err} }()
			private := monOSDMapsTestNextPeer(t, ctx, peers)
			admission := private.nextRequest(t, ctx, 5)
			if admission.Transaction != 0 || admission.Version != 1 || admission.CompatVersion != 1 || len(admission.Front) != 0 {
				t.Fatal("private request did not independently admit its MON", admission)
			}
			if profile == "latest" {
				select {
				case sub := <-private.subscriptions:
					if sub.next != 0 || sub.flags != 1 || len(sub.all) != 1 || sub.hostname != "map-test-host" {
						t.Fatal("latest request was not an isolated ONETIME osdmap subscription", sub)
					}
				case <-ctx.Done():
					t.Fatal("private latest subscription not observed", ctx.Err())
				}
			} else {
				control := private.nextRequest(t, ctx, 6)
				// Pinned MMonGetOSDMap has an 18-byte Paxos prefix followed by
				// full-first/full-last/incremental-first/incremental-last U32s.
				want := make([]byte, 18)
				want[8], want[9] = 255, 255
				for _, bound := range []uint32{7, 10, 11, 20} {
					want = binary.LittleEndian.AppendUint32(want, bound)
				}
				if control.Transaction != 0 || control.Version != 1 || control.CompatVersion != 1 || !bytes.Equal(control.Front, want) || len(control.Middle) != 0 || len(control.Data) != 0 {
					t.Fatal("private range request changed native bounds or added TID correlation", control)
				}
			}
			reply := osdMapsMessage(4, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: 19, Data: []byte{0, 255, 9}}})
			switch profile {
			case "partial-ranges":
				reply = osdMapsMessage(4, [16]byte{1}, []cephmaps.OSDBlob{{Epoch: 12, Data: []byte{8}}}, []cephmaps.OSDBlob{{Epoch: 8, Data: []byte{7}}})
			case "empty-ranges":
				reply = osdMapsMessage(4, [16]byte{1}, nil, nil)
			}
			private.send(t, ctx, reply)
			select {
			case got := <-returned:
				if got.err != nil || !bytes.Equal(got.batch.RawFront, reply.Front) || got.batch.NewestMap != 99 {
					t.Fatal("partial/empty native reply was rejected or treated as range completion", got.batch, got.err)
				}
			case <-ctx.Done():
				t.Fatal("private request waited for an entire requested range", ctx.Err())
			}
			select {
			case <-private.done:
			case <-ctx.Done():
				t.Fatal("private map request left its owned connection running", ctx.Err())
			}
			client.Of(c).Mu.Lock()
			preserved := client.Of(c).Mon == main && client.Of(c).Auth == auth
			client.Of(c).Mu.Unlock()
			if !preserved || !reflect.DeepEqual(before, c.Snapshot()) {
				t.Fatal("private map acquisition changed primary admission/identity", before, c.Snapshot())
			}
			shared := osdMapsMessage(1, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: 11, Data: []byte{6}}})
			primary.send(t, ctx, shared)
			monOSDMapsTestBarrier(t, ctx, c)
			monOSDMapsTestBatch(t, ctx, stream, shared) // A private reply must not enter this FIFO.
		})
	}
}

func TestMonOSDMapRequestCancellationAndClientCloseJoinPrivateConnection(t *testing.T) {
	for _, closer := range []string{"operation", "client", "EOF"} {
		t.Run(closer, func(t *testing.T) {
			pair := net.Pipe
			if closer == "EOF" {
				// A TCP half-close leaves the client's ACK writer running until the
				// reader observes EOF. Closing both ends can race with a pending ACK.
				pair = func() (net.Conn, net.Conn) { return messengertest.TCPPair(t) }
			}
			c, ctx, peers := monOSDMapsTestConnections(t, pair)
			primary := monOSDMapsTestNextPeer(t, ctx, peers)
			operation, cancelOperation := context.WithCancel(ctx)
			defer cancelOperation()
			result := make(chan error, 1)
			go func() { _, err := RequestMaps(operation, c, MapRequest{}); result <- err }()
			private := monOSDMapsTestNextPeer(t, ctx, peers)
			private.nextRequest(t, ctx, 5)
			private.nextRequest(t, ctx, ceph.SubscribeMessage)
			if closer != "EOF" {
				// A subscription ACK without map data does not establish permission
				// or complete the request. The caller's context must still govern it.
				ack := binary.LittleEndian.AppendUint32(nil, 30)
				fsid := [16]byte{1}
				ack = append(ack, fsid[:]...)
				private.send(t, ctx, message.Message{Type: ceph.SubscribeAckMessage, Version: 1, Front: ack})
			}
			var want error
			switch closer {
			case "operation":
				want = context.Canceled
				// The pending private request owns this client's sole MaxInFlight
				// slot. Watch registration and delivery must not require that slot.
				stream, err := WatchMaps(ctx, c, MapOptions{})
				if err != nil {
					t.Fatal(err)
				}
				defer cleanuptest.Close(stream)
				primary.subscription(t, ctx, 0)
				payload := osdMapsMessage(1, [16]byte{1}, nil, []cephmaps.OSDBlob{{Epoch: 7, Data: []byte{8}}})
				primary.send(t, ctx, payload)
				monOSDMapsTestBatch(t, ctx, stream, payload)
				select {
				case err := <-result:
					t.Fatal("ACK-only map request completed before caller cancellation", err)
				default:
				}
				cancelOperation()
			case "EOF":
				want = io.EOF
				if err := private.conn.(*net.TCPConn).CloseWrite(); err != nil {
					t.Fatal(err)
				}
			case "client":
				want = messenger.ErrClosed
				_ = c.Close()
			}
			var unknown *messenger.OutcomeUnknownError
			if err := osdMapsAwaitResult(t, ctx, result); !errors.As(err, &unknown) || !errors.Is(unknown, want) {
				t.Fatal("pending private map request lost its terminal cause", err, want)
			}
			select {
			case <-private.done:
			case <-ctx.Done():
				t.Fatal("cancellation returned without joining private connection cleanup", ctx.Err())
			}
			if closer == "operation" {
				monOSDMapsTestBarrier(t, ctx, c)
				select {
				case p := <-peers:
					t.Fatal("canceled transmitted map request was replayed on another session", p)
				default:
				}
			}
		})
	}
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

func TestMonOSDMapRequestFirstFatalCauseSurvivesCancellationAndCleanup(t *testing.T) {
	for _, closer := range []string{"operation", "client"} {
		t.Run(closer, func(t *testing.T) {
			release := make(chan struct{})
			var releaseOnce sync.Once
			finish := func() { releaseOnce.Do(func() { close(release) }) }
			wrapped := make(chan *clienttest.CleanupConn, 1)
			c, ctx, peers := monOSDMapsTestFixture(t, func(index int, conn net.Conn) net.Conn {
				if index != 1 {
					return conn
				}
				held := &clienttest.CleanupConn{Conn: conn, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
				wrapped <- held
				return held
			})
			t.Cleanup(finish)
			monOSDMapsTestNextPeer(t, ctx, peers)
			operation, cancelOperation := context.WithCancel(ctx)
			defer cancelOperation()
			result := make(chan error, 1)
			go func() {
				_, err := RequestMaps(operation, c, MapRequest{FullFirst: 7, FullLast: 7})
				result <- err
			}()
			private := monOSDMapsTestNextPeer(t, ctx, peers)
			private.nextRequest(t, ctx, 5)
			private.nextRequest(t, ctx, 6)
			var held *clienttest.CleanupConn
			select {
			case held = <-wrapped:
			case <-ctx.Done():
				t.Fatal("private connection wrapper was not owned", ctx.Err())
			}
			client.Of(c).Mu.Lock()
			var source *messenger.Session
			for candidate := range client.Of(c).Sessions {
				if candidate != client.Of(c).Mon {
					source = candidate
				}
			}
			client.Of(c).Mu.Unlock()
			if source == nil {
				t.Fatal("private request did not register an owned session")
			}
			cause := &net.OpError{Op: "read", Net: "tcp", Err: transport.ErrCRC}
			go source.Fail(cause)
			clienttest.AwaitCleanup(t, ctx, held.Closing) // Err/Done published; Fail still owns blocked cleanup.
			closed := make(chan error, 1)
			if closer == "operation" {
				cancelOperation()
			} else {
				go func() { closed <- c.Close() }()
			}
			select {
			case err := <-result:
				t.Fatal("private request returned before joining its blocked cleanup", err)
			default:
			}
			finish()
			var unknown *messenger.OutcomeUnknownError
			if err := osdMapsAwaitResult(t, ctx, result); !errors.As(err, &unknown) || !errors.Is(unknown, cause) {
				t.Fatal("cancellation hid an already published fatal source error", err, cause)
			}
			if closer == "client" {
				select {
				case err := <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("Client.Close did not join the released private request", ctx.Err())
				}
			} else {
				monOSDMapsTestBarrier(t, ctx, c)
			}
		})
	}
}

func TestMonOSDMapRequestCancellationArbitratesPublishedSourceFailure(t *testing.T) {
	for _, closer := range []string{"operation", "client"} {
		for _, failure := range []string{"healthy", "transport", "fatal"} {
			t.Run(closer+"/"+failure, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				base, cancelClient := context.WithCancel(context.Background())
				defer cancelClient()
				operation, cancelOperation := context.WithCancel(base)
				defer cancelOperation()
				c := &clientRef{options: &control.Options{}, core: &client.Core{Ctx: base}}
				conn, peer := net.Pipe()
				release := make(chan struct{})
				held := &clienttest.CleanupConn{Conn: conn, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
				source := messenger.New(&messenger.Transport{Conn: held}, messenger.Config{})
				t.Cleanup(func() { close(release); source.Fail(messenger.ErrClosed); source.Wait(); _ = peer.Close() })
				var cause error
				switch failure {
				case "transport":
					cause = io.EOF
				case "fatal":
					cause = &net.OpError{Op: "read", Net: "tcp", Err: transport.ErrCRC}
				}
				if cause != nil {
					go source.Fail(cause)
					clienttest.AwaitCleanup(t, ctx, held.Closing)
				}
				if closer == "operation" {
					cancelOperation()
				} else {
					cancelClient()
				}
				// Exercise the actual Send/wait error arbitration with both events
				// already published. The public join test deliberately leaves select
				// ordering free; this checks the cancellation branch independently.
				err := c.requestedOSDMapError(source, operation.Err())
				if failure == "fatal" {
					if err != cause {
						t.Fatal("local cancellation replaced the first fatal source cause", err, cause)
					}
				} else {
					want := context.Canceled
					if closer == "client" {
						want = messenger.ErrClosed
					}
					if !errors.Is(err, want) {
						t.Fatal("nonfatal source replaced normal cancellation/shutdown", err, want)
					}
				}
				select {
				case <-held.Cleaned:
					t.Fatal("error arbitration required source cleanup to finish")
				default:
				}
			})
		}
	}
}

func TestRequestedOSDMapDeliveredBeforeCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	c := &clientRef{core: &client.Core{Ctx: t.Context()}}
	local, peer := net.Pipe()
	defer cleanuptest.Close(peer)
	s := messenger.New(&messenger.Transport{Conn: local}, messenger.Config{})
	defer s.Fail(messenger.ErrClosed)
	response := make(chan MapBatch, 1)
	cancel()
	// Both select arms are ready. Exercise the cancellation fallback too.
	for range 100 {
		response <- MapBatch{NewestMap: 17}
		got, err := c.awaitRequestedOSDMap(ctx, s, response)
		if err != nil || got.NewestMap != 17 {
			t.Fatal(got, err)
		}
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
