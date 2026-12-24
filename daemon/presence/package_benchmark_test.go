package presence

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
)

func BenchmarkDecodeTellCommand(b *testing.B) {
	for _, n := range []int{0, 1 << 20} {
		b.Run(fmt.Sprintf("input=%dB", n), func(b *testing.B) {
			p := Peer{options: ListenerOptions{MaxFrameSize: 2 << 20}}
			m := command.TellCommand(ceph.FSID{1}, []string{`{"prefix":"status"}`}, make([]byte, n))
			m.Transaction = 7
			b.SetBytes(int64(len(m.Front) + len(m.Data)))
			b.ReportAllocs()
			for b.Loop() {
				var in InboundMessage
				ok, err := p.decode(m, &in)
				if err != nil || !ok || in.Command == nil || in.Command.Transaction != 7 || len(in.Command.Input) != n {
					b.Fatalf("unexpected command for %d bytes, error %v", n, err)
				}
			}
		})
	}
}
