package command

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func BenchmarkCommandReply(b *testing.B) {
	for _, n := range []int{64, 1 << 20} {
		b.Run(fmt.Sprintf("%dB", n), func(b *testing.B) {
			b.ReportAllocs()
			m, err := CommandReplyFor(ceph.MgrCommandMessage, 1, ceph.Result{Message: "ok", Data: make([]byte, n)}, 0)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(n))
			for b.Loop() {
				got, err := CommandReply(m, 0)
				if err != nil || got.Message != "ok" || len(got.Data) != n {
					b.Fatal("command reply", err)
				}
			}
		})
	}
}
