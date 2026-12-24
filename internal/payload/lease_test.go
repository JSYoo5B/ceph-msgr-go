package payload

import "testing"

// BenchmarkLeaseHandoff follows a canceled call through write completion
// and the final acknowledgement of a retained frame.
func BenchmarkLeaseHandoff(b *testing.B) {
	ctx := b.Context()
	released := 0
	b.ReportAllocs()
	for b.Loop() {
		call := New(func() { released++ })
		writer := From(call.Context(ctx)).Hold()
		retained := writer.Hold()
		call.Release()
		writer.Release()
		retained.Release()
	}
	if released != b.N {
		b.Fatalf("released %d reservations, want %d", released, b.N)
	}
}
