package mgr

import (
	"fmt"
	"testing"

	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
)

func BenchmarkDecodeDigest(b *testing.B) {
	for _, n := range []int{128, 64 << 10} {
		b.Run(fmt.Sprintf("%dB", n), func(b *testing.B) {
			b.ReportAllocs()
			m, err := EncodeMonMgrDigest([]byte("{}"), make([]byte, n), 0)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(m.Front)))
			for b.Loop() {
				got, err := DecodeDigest(m, 0)
				if err != nil || len(got.Health) != n || len(got.MonStatus) != 2 {
					b.Fatal("digest", err)
				}
			}
		})
	}
}

func BenchmarkCounterReport(b *testing.B) {
	for _, n := range []int{1, 2000} {
		b.Run(fmt.Sprintf("paths=%d", n), func(b *testing.B) {
			var schema MgrCounterSchema
			counts := make([]uint64, n)
			var report cephmgr.MgrDaemonReport
			for i := range n {
				report.Declare = append(report.Declare, cephmgr.MgrPerfCounterType{Path: fmt.Sprintf("daemon.counter.%04d", n-i)})
				counts[i] = uint64(i)
			}
			report.Packed = packed(counts...)
			if _, err := schema.Apply(report, 0); err != nil {
				b.Fatal(err)
			}
			report.Declare = nil
			b.ReportAllocs()
			b.SetBytes(int64(len(report.Packed)))
			for b.Loop() {
				next := schema.Clone()
				values, err := next.Apply(report, 0)
				if err != nil || len(values) != n || values[0].Path != "daemon.counter.0001" || values[n-1].Value != uint64(n-1) {
					b.Fatal("report", err)
				}
				schema = next
			}
		})
	}
}
