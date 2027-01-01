package client

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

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

func BenchmarkManagerBeforeWrite(b *testing.B) {
	c := Core{Config: Config{ManagerChanged: errors.New("manager changed")}, Auth: &cephx.Client{GlobalID: 42}, MgrMap: cephmaps.Mgr{Available: true, Name: "active", GlobalID: 7, Addresses: []ceph.Address{{Nonce: 1}, {Nonce: 2}}}}
	binding := BindManager(c.MgrMap, 42)
	b.ReportAllocs()
	for b.Loop() {
		if err := c.ManagerBeforeWrite(nil, binding); err != nil {
			b.Fatal(err)
		}
	}
}
