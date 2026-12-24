package mon

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func BenchmarkEncodeConfig(b *testing.B) {
	for _, n := range []int{1, 1024} {
		b.Run(fmt.Sprintf("entries=%d", n), func(b *testing.B) {
			config := Config{Config: make(map[string]string, n)}
			for i := range n {
				config.Config[fmt.Sprintf("option_%04d", i)] = "enabled"
			}
			b.ReportAllocs()
			for b.Loop() {
				m, err := encodeMessage(config, 0, 1<<20)
				if err != nil || m.Type != ceph.ConfigMessage || len(m.Front) < n*len("option_0000enabled") {
					b.Fatalf("unexpected config type %d, size %d, error %v", m.Type, len(m.Front), err)
				}
			}
		})
	}
}
