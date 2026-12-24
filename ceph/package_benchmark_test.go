package ceph

import "testing"

func BenchmarkParseFSID36B(b *testing.B) {
	const text = "00112233-4455-6677-8899-aabbccddeeff"
	want := FSID{0, 17, 34, 51, 68, 85, 102, 119, 136, 153, 170, 187, 204, 221, 238, 255}
	b.ReportAllocs()
	b.SetBytes(int64(len(text)))
	for b.Loop() {
		got, err := ParseFSID(text)
		if err != nil || got != want {
			b.Fatalf("parse FSID: %v, %v", got, err)
		}
	}
}
