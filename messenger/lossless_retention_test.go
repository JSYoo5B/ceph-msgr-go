package messenger

import (
	"errors"
	"net"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func liveLinkHeap() int64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

// BenchmarkLinkRetention models a stalled peer without a transport. Two writes
// await ACK and up to two more sends wait in the queue.
// Run with -benchtime=1x in an idle process. Live heap deltas include runtime noise. The caller keeps its input and all handles
// through the last sample, but drops the link with one unread inbound copy.
func BenchmarkLinkRetention(b *testing.B) {
	for _, end := range []string{"ack", "resume", "reset", "close", "byte-resume"} {
		b.Run(end, func(b *testing.B) {
			m := message.Message{Sequence: 1, Data: make([]byte, 1<<20)}
			ctx := b.Context()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				b.StopTimer()
				base := liveLinkHeap()
				b.StartTimer()
				l := benchmarkReadyLink()
				l.done = make(chan struct{})
				l.reg.config.MaxQueued = 4
				var held [4]*Outbound
				count := len(held)
				if end == "byte-resume" {
					l.reg.config.MaxQueuedBytes = 2 * m.FrameSize()
					count = 2
				}
				for i := range count {
					o, err := l.Send(ctx, 1, m)
					if err != nil {
						b.Fatal(err)
					}
					held[i] = o
				}
				for range 2 {
					l.nextOutboundLocked()
				}
				if _, err := l.Send(ctx, 1, m); err == nil {
					b.Fatal("accepted over limit")
				}
				if !l.received(l.attempt, m) {
					b.Fatal("receive")
				}
				b.StopTimer()
				peak := liveLinkHeap() - base
				b.StartTimer()
				switch end {
				case "reset":
					l.resetSessionLocked(ErrClosed)
				case "close":
					l.closeLocked(ErrClosed)
				default:
					if end == "resume" || end == "byte-resume" {
						l.requeueLocked()
						l.discardRequeuedUpToLocked(1)
					}
					for len(l.queue) > 0 {
						l.nextOutboundLocked()
					}
					l.ackLocked(l.outSeq)
				}
				b.StopTimer()
				drained := liveLinkHeap() - base
				runtime.KeepAlive(l)
				handles := liveLinkHeap() - base
				runtime.KeepAlive(held)
				runtime.KeepAlive(m)
				b.ReportMetric(float64(peak), "peak-live-B")
				b.ReportMetric(float64(drained), "drained-live-B")
				b.ReportMetric(float64(handles), "handles-live-B")
				b.StartTimer()
			}
		})
	}
}

func TestRetainedOutboundReleasesLink(t *testing.T) {
	l := benchmarkReadyLink()
	ref := weak.Make(l)
	o, err := l.Send(t.Context(), 1, message.Message{})
	if err != nil {
		t.Fatal(err)
	}
	done := o.Done()
	l.nextOutboundLocked()
	l.ackLocked(1)
	if !l.received(l.attempt, message.Message{Sequence: 1, Data: make([]byte, 1<<20)}) {
		t.Fatal("receive")
	}
	l = nil
	runtime.GC()
	if ref.Value() != nil {
		t.Fatal("completed send retained the link and unread payload")
	}
	if done != o.Done() || o.AcknowledgedIn() != 1 || o.Result(t.Context()) != nil {
		t.Fatal("lost completion")
	}
}

func TestLosslessByteBudget(t *testing.T) {
	l := benchmarkReadyLink()
	l.done = make(chan struct{})
	l.reg.config.MaxQueued = 8
	m := message.Message{Front: []byte{1}, Middle: []byte{2}, Data: make([]byte, 1024)}
	size := m.FrameSize()
	l.reg.config.MaxQueuedBytes = 3 * size
	send := func(id uint64) *Outbound {
		t.Helper()
		m.Transaction = id
		o, err := l.Send(t.Context(), l.identity.Generation, m)
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	full := func() {
		t.Helper()
		if o, err := l.Send(t.Context(), l.identity.Generation, message.Message{}); o != nil || !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("overflow: %v, %v", o, err)
		}
		if l.queuedBytes != 3*size {
			t.Fatalf("charge %d", l.queuedBytes)
		}
	}
	first, second := send(1), send(2)
	l.nextOutboundLocked()
	l.nextOutboundLocked()
	third := send(3)
	full()
	l.requeueLocked()
	full()
	l.identity.Generation++
	l.discardRequeuedUpToLocked(1)
	if first.AcknowledgedIn() != 2 || l.queuedBytes != 2*size {
		t.Fatal("resume ACK")
	}
	if _, err := l.Send(t.Context(), 1, m); !errors.Is(err, ErrStaleGeneration) {
		t.Fatal(err)
	}
	fourth := send(4)
	full()
	if got := l.nextOutboundLocked(); got.Transaction != 2 || got.Sequence != 2 {
		t.Fatal("replay order")
	}
	l.ackLocked(2)
	if written, more := second.WrittenIn(); !slices.Equal(written, []uint64{1, 2}) || more != 0 {
		t.Fatal(written)
	}
	l.nextOutboundLocked()
	l.resetSessionLocked(ErrClosed)
	var unknown *OutcomeUnknownError
	if !errors.As(third.Result(t.Context()), &unknown) || !errors.Is(fourth.Result(t.Context()), ErrNotSent) || l.queuedBytes != 0 {
		t.Fatal("reset outcomes")
	}
	last := send(5)
	l.closeLocked(ErrClosed)
	if l.queuedBytes != 0 || !errors.Is(last.Result(t.Context()), ErrNotSent) {
		t.Fatal("close")
	}
}

func TestConcurrentLosslessReservations(t *testing.T) {
	l := benchmarkReadyLink()
	l.reg.config.MaxQueued = 32
	m := message.Message{Data: make([]byte, 256<<10)}
	l.reg.config.MaxQueuedBytes = 3*m.FrameSize() - 1
	var group sync.WaitGroup
	for range 32 {
		group.Go(func() {
			if _, err := l.Send(t.Context(), 1, m); err != nil && !errors.Is(err, ErrLimitExceeded) {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if len(l.queue) != 2 || l.queuedBytes != 2*m.FrameSize() || l.reserved != 0 {
		t.Fatalf("queued %d, bytes %d, reserved %d", len(l.queue), l.queuedBytes, l.reserved)
	}
	for _, o := range l.queue {
		done := o.Done()
		group.Go(func() {
			if _, err := o.State(); err != nil {
				t.Error(err)
			}
			if written, more := o.WrittenIn(); more != 0 || len(written) > 1 {
				t.Errorf("unexpected history %v, %d", written, more)
			}
			if got := o.AcknowledgedIn(); got > 1 {
				t.Errorf("unexpected ACK generation %d", got)
			}
			if err := o.Result(t.Context()); err != nil || done != o.Done() {
				t.Errorf("completion: %v", err)
			}
		})
	}
	for len(l.queue) > 0 {
		l.nextOutboundLocked()
	}
	l.ackLocked(l.outSeq)
	group.Wait()
}

func TestLosslessBlockedWriterKeepsCharge(t *testing.T) {
	r := decisionRegistry(t, StatefulServer)
	m := message.Message{Data: make([]byte, 32<<10)}
	r.config.MaxQueuedBytes = 2 * m.FrameSize()
	l := decisionLink(r, linkReady)
	conn, peer := net.Pipe()
	defer func() { _ = peer.Close() }()
	defer l.Close()
	l.transport = &Transport{Conn: conn, writer: transport.NewWriter(conn, r.config.MessageLimit)}
	l.stop = make(chan struct{})
	r.wg.Add(1)
	go l.writeLoop(l.transport, l.attempt, l.stop)
	writing, err := l.Send(t.Context(), 1, m)
	if err != nil {
		t.Fatal(err)
	}
	// Reading a single byte establishes that the writer has left the queue.
	if err := peer.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	queued, err := l.Send(t.Context(), 1, m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Send(t.Context(), 1, message.Message{}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatal(err)
	}
	l.Close()
	var unknown *OutcomeUnknownError
	if !errors.As(writing.Result(t.Context()), &unknown) || !errors.Is(queued.Result(t.Context()), ErrNotSent) {
		t.Fatal("wrong outcomes on blocked write")
	}
}

func TestLinkReleasesAcknowledgedPayloads(t *testing.T) {
	l := decisionLink(decisionRegistry(t, PeerReuse), linkReady)
	var handles []*Outbound
	for i := byte(1); i <= 5; i++ {
		o, err := l.Send(t.Context(), 1, message.Message{Front: []byte{i}, Middle: []byte{i}, Data: []byte{i}})
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, o)
	}
	// No workers run on this link. Keep each backing array across the moves.
	queue := l.queue
	for range 4 {
		l.nextOutboundLocked()
	}
	if queue[0] != nil || queue[3] != nil || queue[4] != handles[4] {
		t.Fatal("writer retained or displaced an outbound")
	}
	sent := l.sent
	l.ackLocked(1)
	if sent[0] != nil || sent[1] != handles[1] {
		t.Fatal("sent prefix retained or suffix lost")
	}
	l.requeueLocked()
	requeued := l.queue
	l.discardRequeuedUpToLocked(2)
	if requeued[0] != nil || requeued[1] != handles[2] {
		t.Fatal("requeued prefix retained or suffix lost")
	}
	for _, o := range handles[:2] {
		if o.message.Front != nil || o.message.Middle != nil || o.message.Data != nil {
			t.Fatal("completed handle kept message bytes")
		}
		written, more := o.WrittenIn()
		if err := o.Result(t.Context()); err != nil || o.AcknowledgedIn() != 1 || o.Generation() != 1 || len(written) != 1 || written[0] != 1 || more != 0 {
			t.Fatalf("lost completion history: %v, %v", err, written)
		}
	}
	for i := byte(3); i <= 5; i++ {
		m := l.nextOutboundLocked()
		if m.Sequence != uint64(i) || m.Front[0] != i || m.Middle[0] != i || m.Data[0] != i {
			t.Fatalf("out of order at %d: %+v", i, m)
		}
	}
}
