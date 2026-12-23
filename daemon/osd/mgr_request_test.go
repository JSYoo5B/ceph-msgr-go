package osd

import (
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestOSDReceivesScrubAndForceRecoveryFromAGoManager(t *testing.T) {
	manager, l := testManager(t)
	o := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
	ctx := daemontest.Bounded(t)
	s, err := o.DialManager(ctx, presence.ManagerDial{GlobalID: manager.Identity().GlobalID, Addresses: l.State().Advertised})
	if err != nil {
		t.Fatal(err)
	}
	p, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pgs := []cephosd.SPGID{{PG: ceph.PGID{Pool: 1, Seed: 3}, Shard: -1}}
	for _, r := range []cephosd.OSDScrub2{{}, {Deep: true}, {Repair: true}} {
		r.PGs, r.Epoch = pgs, 42
		if err := p.Scrub(ctx, r); err != nil {
			t.Fatal(err)
		}
		m, err := s.Next(ctx)
		if err != nil || !reflect.DeepEqual(m.Scrub, &r) {
			t.Fatal(m, err)
		}
	}
	for _, opt := range []uint8{1, 2, 5, 6} {
		r := cephosd.OSDForceRecovery{PGs: pgs, Options: opt}
		if err := p.ForceRecovery(ctx, r); err != nil {
			t.Fatal(err)
		}
		m, err := s.Next(ctx)
		if err != nil || !reflect.DeepEqual(m.ForceRecovery, &r) {
			t.Fatal(m, err)
		}
	}
	_ = p.Close()
	for _, err := range []error{p.Scrub(ctx, cephosd.OSDScrub2{}), p.ForceRecovery(ctx, cephosd.OSDForceRecovery{})} {
		if !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal("stale", err)
		}
	}
}
