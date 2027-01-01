package mds

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func BenchmarkDecodePeerFindIno1Request(b *testing.B) {
	m, err := findIno(7, 42).encode(4096)
	if err != nil {
		b.Fatal(err)
	}
	decode := decodeMDSPeer(4096)
	b.SetBytes(int64(len(m.Front)))
	b.ReportAllocs()
	for b.Loop() {
		v, err := decode(nil, messenger.LinkIdentity{}, m)
		got, ok := v.(*mdsPeerDecoded)
		if err != nil || !ok || got.content == nil || got.content.FindIno == nil || got.content.FindIno.Ino != 42 {
			b.Fatalf("unexpected FindIno %v, error %v", v, err)
		}
	}
}
