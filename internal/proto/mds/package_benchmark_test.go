package mds

import (
	"fmt"
	"testing"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
)

func BenchmarkDecodeClientRequest(b *testing.B) {
	for _, n := range []int{0, 64} {
		b.Run(fmt.Sprintf("%dReleases", n), func(b *testing.B) {
			b.ReportAllocs()
			input := cephmds.ClientRequest{Op: cephmds.OpMkdir, Path: cephmds.FilePath{Ino: 1, Path: "a/b"}, Releases: make([]cephmds.RequestRelease, n)}
			for i := range input.Releases {
				input.Releases[i] = cephmds.RequestRelease{Ino: uint64(i + 2), CapID: uint64(i + 1)}
			}
			m, err := EncodeClientRequest(input, allMDSFeatures)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(m.Front)))
			for b.Loop() {
				got, err := DecodeClientRequest(m, 0)
				if err != nil || got.Path.Path != input.Path.Path || len(got.Releases) != n {
					b.Fatal("client request", err)
				}
			}
		})
	}
}
