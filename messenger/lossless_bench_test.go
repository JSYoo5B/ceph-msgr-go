package messenger

import (
	"testing"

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
