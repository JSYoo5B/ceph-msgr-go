package objectsession

import "testing"

func BenchmarkTake1Transaction(b *testing.B) {
	b.ReportAllocs()
	sessions := New(nil, Role{}, 1)
	var prior uint64
	for b.Loop() {
		id, err := sessions.take()
		if err != nil || id != prior+1 {
			b.Fatal(id, err)
		}
		prior = id
	}
}
