package client

import "testing"

func BenchmarkCallBudget1Slot(b *testing.B) {
	b.ReportAllocs()
	ctx := b.Context()
	_ = ctx.Done() // Allocate the lifetime channel before timing admission.
	core := Core{Ctx: ctx, Calls: make(chan struct{}, 1)}
	owner := make(chan struct{})
	for b.Loop() {
		if err := core.AcquireCall(ctx, owner); err != nil {
			b.Fatal(err)
		}
		core.ReleaseCall()
	}
}
