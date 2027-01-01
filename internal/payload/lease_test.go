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

func TestLeaseBorrowAndLastRelease(t *testing.T) {
	ctx := t.Context()
	unmetered := From(ctx)
	if unmetered.Hold() != nil || unmetered.Context(ctx) != ctx {
		t.Fatal("unexpected metered context")
	}
	unmetered.Release()
	released := 0
	call := New(func() { released++ })
	borrowed := From(call.Context(ctx))
	if borrowed != call {
		t.Fatal("lease not borrowed")
	}
	writer := borrowed.Hold()
	retained := writer.Hold()
	call.Release()
	writer.Release()
	if released != 0 {
		t.Fatal("reservation released while retained")
	}
	retained.Release()
	if released != 1 {
		t.Fatal("reservation releases", released)
	}
}
