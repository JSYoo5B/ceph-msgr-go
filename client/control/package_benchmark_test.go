package control

import (
	"fmt"
	"testing"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
)

func BenchmarkMinimumRelease(b *testing.B) {
	c := &Client{core: &client.Core{Auth: &cephx.Client{GlobalID: 42}}}
	c.core.MonMap.MinimumRelease = 20
	c.core.MgrMap.AvailableModules = make([]cephmaps.ModuleInfo, 32)
	b.ReportAllocs()
	for b.Loop() {
		if c.minimumRelease() != 20 {
			b.Fatal("lost minimum release")
		}
	}
}

func BenchmarkSnapshot(b *testing.B) {
	for _, count := range []int{1, 32} {
		b.Run(fmt.Sprintf("modules=%d", count), func(b *testing.B) {
			c := &Client{core: &client.Core{Auth: &cephx.Client{GlobalID: 42}}}
			for i := range count {
				module := cephmaps.ModuleInfo{
					Name: fmt.Sprintf("module%d", i),
					Options: map[string]cephmaps.ModuleOption{
						"mode": {Name: "mode", EnumAllowed: []string{"on", "off"}},
					},
				}
				c.core.MgrMap.AvailableModules = append(c.core.MgrMap.AvailableModules, module)
			}
			b.ReportAllocs()
			for b.Loop() {
				modules := c.Snapshot().Manager.AvailableModules
				if len(modules) != count || len(modules[count-1].Options["mode"].EnumAllowed) != 2 {
					b.Fatal("incomplete module snapshot")
				}
			}
		})
	}
}

func BenchmarkServiceMapConversion(b *testing.B) {
	for _, n := range []int{1, 1024} {
		b.Run(fmt.Sprintf("daemons=%d", n), func(b *testing.B) {
			daemons := make(map[string]mgr.ServiceDaemon, n)
			for i := range n {
				daemons[fmt.Sprint(i)] = mgr.ServiceDaemon{StartSec: 1}
			}
			m := mgr.ServiceMap{Services: map[string]mgr.Service{"rgw": {Daemons: daemons}}}
			b.ReportAllocs()
			for b.Loop() {
				got := publicServiceMap(m)
				if len(got.Services["rgw"].Daemons) != n || got.Services["rgw"].Daemons["0"].Started.Seconds != 1 {
					b.Fatal("service conversion")
				}
			}
		})
	}
}
