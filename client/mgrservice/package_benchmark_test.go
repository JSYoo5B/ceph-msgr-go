package mgrservice

import (
	"fmt"
	"testing"

	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
)

func BenchmarkConfigure(b *testing.B) {
	for _, size := range []int{0, 4096} {
		b.Run(fmt.Sprintf("extension=%dB", size), func(b *testing.B) {
			s := &Service{configure: cephmgr.Configure{StatsThreshold: 7, Extension: make([]byte, size)}}
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				cfg := s.Configure()
				if cfg.StatsThreshold != 7 || len(cfg.Extension) != size {
					b.Fatal("incomplete service configuration")
				}
			}
		})
	}
}
