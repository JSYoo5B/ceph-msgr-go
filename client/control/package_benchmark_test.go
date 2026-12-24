package control

import (
	"fmt"
	"testing"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
)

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
