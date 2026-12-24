package mgr

import (
	"fmt"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
)

func BenchmarkDecodeHealthDigest(b *testing.B) {
	for _, n := range []int{128, 256 << 10} {
		b.Run(fmt.Sprintf("%dB", n), func(b *testing.B) {
			view := roleView{admission: &daemoncore.Admission{Generation: 1, MaxFrameSize: 1 << 20}}
			health := []byte(`{"detail":"` + strings.Repeat("a", n-len(`{"detail":""}`)) + `"}`)
			m, err := mgrproto.EncodeMonMgrDigest([]byte("{}"), health, view.admission.MaxFrameSize)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(m.Front)))
			b.ReportAllocs()
			for b.Loop() {
				got, err := view.decode(m)
				if err != nil || got.Generation != 1 || got.Digest == nil || len(got.Digest.Health) != n {
					b.Fatalf("unexpected digest for %d bytes, error %v", n, err)
				}
			}
		})
	}
}
