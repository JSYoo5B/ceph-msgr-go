package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestRequestMapsLocalRefusals(t *testing.T) {
	c, ctx, peers := monOSDMapsTestFixture(t)
	for _, r := range []MapRequest{{FullFirst: 1}, {FullLast: 1}, {FullFirst: 2, FullLast: 1}, {IncrementalFirst: 1}, {IncrementalLast: 1}, {IncrementalFirst: 2, IncrementalLast: 1}} {
		if _, err := RequestMaps(ctx, c, r); !errors.Is(err, cephosd.ErrRequest) {
			t.Fatal(r, err)
		}
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := RequestMaps(canceled, c, MapRequest{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := RequestMaps(ctx, c, MapRequest{}); !errors.Is(err, messenger.ErrClosed) || len(peers) > 1 {
		t.Fatal(err, len(peers))
	}
}

func TestRequestMapsCanceledDuringAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, ctx, peers := monOSDMapsTestFixture(t)
		monOSDMapsTestNextPeer(t, ctx, peers)
		core := client.Of(c)
		if err := core.AcquireCall(ctx, nil); err != nil {
			t.Fatal(err)
		}
		defer core.ReleaseCall()
		call, stop := context.WithCancel(ctx)
		defer stop()
		done := clienttest.Go(func() (MapBatch, error) {
			return RequestMaps(call, c, MapRequest{FullFirst: 1, FullLast: 1})
		})
		synctest.Wait()
		select {
		case got := <-done:
			t.Fatal("bypassed occupied slot", got.Err)
		default:
		}
		stop()
		select {
		case got := <-done:
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(got.Err, context.Canceled) || errors.As(got.Err, &unknown) {
				t.Fatal("unsent map request", got.Err)
			}
		case <-ctx.Done():
			t.Fatal("map admission did not stop", ctx.Err())
		}
		if len(core.Calls) != 1 || len(peers) != 0 {
			t.Fatal("canceled admission took the slot or dialed a private MON")
		}
	})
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
			admission := private.nextRequest(t, ctx, ceph.MonGetMapMessage)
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
				requestFrame := private.nextRequest(t, ctx, ceph.MonGetOSDMapMessage)
				// Pinned MMonGetOSDMap has an 18-byte Paxos prefix followed by
				// full-first/full-last/incremental-first/incremental-last U32s.
				want := binary.LittleEndian.AppendUint64(nil, 0)
				want = binary.LittleEndian.AppendUint16(want, 0xffff)
				want = binary.LittleEndian.AppendUint64(want, 0)
				for _, bound := range []uint32{7, 10, 11, 20} {
					want = binary.LittleEndian.AppendUint32(want, bound)
				}
				if requestFrame.Transaction != 0 || requestFrame.Version != 1 || requestFrame.CompatVersion != 1 || !bytes.Equal(requestFrame.Front, want) || len(requestFrame.Middle) != 0 || len(requestFrame.Data) != 0 {
					t.Fatal("private range request changed native bounds or added TID correlation", requestFrame)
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
			private.nextRequest(t, ctx, ceph.MonGetMapMessage)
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
			private.nextRequest(t, ctx, ceph.MonGetMapMessage)
			private.nextRequest(t, ctx, ceph.MonGetOSDMapMessage)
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
	// A buffered delivery wins even when both signals are ready.
	response <- MapBatch{NewestMap: 17}
	if got, err := c.awaitRequestedOSDMap(ctx, s, response); err != nil || got.NewestMap != 17 {
		t.Fatal(got, err)
	}

	// Force the cancellation arm, then deliver before it checks for a map.
	gate := &clienttest.LoopGate{Context: ctx, Entered: make(chan struct{}), Release: make(chan struct{})}
	gate.Armed.Store(true)
	defer gate.Unblock()
	done := clienttest.Go(func() (MapBatch, error) {
		return c.awaitRequestedOSDMap(gate, s, response)
	})
	select {
	case <-gate.Entered:
	case result := <-done:
		t.Fatal("returned before checking cancellation", result)
	case <-time.After(5 * time.Second):
		t.Fatal("did not observe cancellation")
	}
	response <- MapBatch{NewestMap: 18}
	gate.Unblock()
	if got := clienttest.Receive(t, done); got.Err != nil || got.Value.NewestMap != 18 {
		t.Fatal(got)
	}
}
