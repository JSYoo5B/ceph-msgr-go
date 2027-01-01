package messenger

import (
	"context"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// BenchmarkLinkOwnership isolates queue admission and owned copies without
// a transport, decoder, ACK or concurrent queue consumer. The empty case
// includes the send handle and Done channel or the receive notification.
func BenchmarkLinkOwnership(b *testing.B) {
	for _, size := range []struct {
		name        string
		front, data int
	}{{"empty", 0, 0}, {"small", 117, 0}, {"4MiB", 117, 4 << 20}} {
		m := message.Message{Front: make([]byte, size.front), Data: make([]byte, size.data)}
		b.Run(size.name+"/send", func(b *testing.B) {
			l := benchmarkReadyLink()
			ctx := b.Context()
			b.SetBytes(int64(m.FrameSize() - message.HeaderSize))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := l.Send(ctx, 1, m); err != nil {
					b.Fatal(err)
				}
				l.queue[0] = nil
				l.queue = l.queue[:0]
			}
		})
		b.Run(size.name+"/receive", func(b *testing.B) {
			l := benchmarkReadyLink()
			msg := m
			b.SetBytes(int64(m.FrameSize() - message.HeaderSize))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				msg.Sequence++
				if !l.received(l.attempt, msg) || len(l.inbound) != 1 {
					b.Fatal("message not queued")
				}
				l.inbound[0] = LinkMessage{}
				l.inbound = l.inbound[:0]
				l.inboundBytes = l.inboundBytes[:0]
				l.inboundTotal = 0
			}
		})
	}
}

func benchmarkReadyLink() *Link {
	return &Link{
		reg:   &Lossless{config: LosslessConfig{MessageLimit: 16 << 20, MaxQueued: 1, MaxInboundMessages: 1, MaxInboundBytes: 16 << 20}},
		state: linkReady, identity: LinkIdentity{Generation: 1}, changed: make(chan struct{}),
		queue: make([]*Outbound, 0, 1), inbound: make([]LinkMessage, 0, 1), inboundBytes: make([]int, 0, 1),
	}
}

// BenchmarkIdleLinkMemory includes both ends of a pipe and both transport
// loops, without handshake state or daemon queues. Use a single iteration.
func BenchmarkIdleLinkMemory(b *testing.B) {
	const count = 64
	for b.Loop() {
		links := make([]*Link, count)
		peers := make([]net.Conn, count)
		base := liveLinkHeap()
		for i := range links {
			r := &Lossless{links: make(map[ceph.Address]*Link), config: LosslessConfig{Policy: StatefulServer, KeepaliveInterval: time.Minute, KeepaliveTimeout: 2 * time.Minute, WriteTimeout: 5 * time.Second, MaxQueued: 32, MessageLimit: 1 << 20}}
			l := decisionLink(r, linkReady)
			c, peer := net.Pipe()
			links[i], peers[i] = l, peer
			l.mu.Lock()
			l.installLocked(&Transport{Conn: c, reader: transport.NewReader(c, 0), writer: transport.NewWriter(c, 0)})
			l.mu.Unlock()
		}
		idle := liveLinkHeap()
		for i, l := range links {
			var last *Outbound
			for n := range byte(32) {
				o, err := l.Send(b.Context(), 1, ping(n))
				if err != nil {
					b.Fatal(err)
				}
				last = o
			}
			peer := peers[i]
			if err := peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				b.Fatal(err)
			}
			reader := transport.NewReader(peer, 0)
			for range 32 {
				f, err := reader.Read()
				if err != nil || f.Tag != transport.Message {
					b.Fatal("burst", err)
				}
			}
			if err := transport.NewWriter(peer, 0).Write(transport.Frame{Tag: transport.Ack, Segments: [][]byte{u64Payload(32)}}); err != nil {
				b.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(b.Context(), 5*time.Second)
			err := last.Result(ctx)
			cancel()
			if err != nil {
				b.Fatal(err)
			}
			if err := peer.SetDeadline(time.Time{}); err != nil {
				b.Fatal(err)
			}
		}
		runtime.GC()
		after := liveLinkHeap()
		b.ReportMetric(float64(idle-base)/count, "idle-B/link")
		b.ReportMetric(float64(after-base)/count, "after-burst-B/link")
		for i, l := range links {
			l.Close()
			_ = peers[i].Close()
			l.reg.wg.Wait()
		}
	}
}
