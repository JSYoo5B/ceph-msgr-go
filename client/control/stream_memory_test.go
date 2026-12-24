package control

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func streamClient(ctx context.Context) *Client {
	return &Client{options: Options{MaxFrameSize: 8 << 20}, core: &client.Core{
		Ctx: ctx, Auth: &cephx.Client{}, MonReady: true, FSID: ceph.FSID{1},
		Mon: messenger.New(&messenger.Transport{}, messenger.Config{}),
	}}
}

// A watch has a single owner per topic. Concurrent map observers instead
// receive independent projections. Immutable strings are shared, but each
// observer owns its module option tables and nested slices.
func BenchmarkMapObservers(b *testing.B) {
	c := streamClient(b.Context())
	c.core.Mon = nil
	c.core.MonMap = maps.Mon{Epoch: 1, Members: []maps.MonMember{{Name: "a"}, {Name: "b"}, {Name: "c"}}}
	c.core.MgrMap.Epoch = 1
	for i := range 64 {
		options := make(map[string]cephmaps.ModuleOption)
		for j := range 32 {
			options[fmt.Sprint(j)] = cephmaps.ModuleOption{Tags: []string{"tag"}, EnumAllowed: []string{"on", "off"}}
		}
		c.core.MgrMap.AvailableModules = append(c.core.MgrMap.AvailableModules, cephmaps.ModuleInfo{Name: fmt.Sprint(i), Options: options})
	}
	for _, n := range []int{1, 4} {
		b.Run(fmt.Sprintf("MON/%d", n), func(b *testing.B) {
			results := make([]MonitorState, n)
			for b.Loop() {
				for i := range results {
					v, err := c.WaitMonMap(b.Context(), 0)
					if err != nil {
						b.Fatal(err)
					}
					results[i] = v
				}
			}
			b.ReportMetric(float64(n*cap(results[0].Members)), "member-slots")
		})
		b.Run(fmt.Sprintf("MGR/%d", n), func(b *testing.B) {
			results := make([]ManagerState, n)
			for b.Loop() {
				for i := range results {
					v, err := c.WaitMgrMap(b.Context(), 0)
					if err != nil {
						b.Fatal(err)
					}
					results[i] = v
				}
			}
			b.ReportMetric(float64(n*cap(results[0].AvailableModules)), "module-slots")
		})
	}
}

// Compare payload bytes reachable through a slow consumer with the FIFO
// estimate. Neither number includes allocator overhead or a transport.
func BenchmarkControlStreamRetention(b *testing.B) {
	const size = 1 << 20
	value := strings.Repeat("x", size)
	b.Run("replace", func(b *testing.B) {
		c := streamClient(b.Context())
		s := newConfigStream(c, b.Context(), func() {}, 2<<20)
		c.monWatches().config = s
		s.watch.source = c.core.Mon
		m := configTestMessage("a", value)
		for b.Loop() {
			for range 4 {
				if err := c.handleConfig(c.core.Mon, m); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.ReportMetric(float64(len(s.pending["a"])), "live-text-B")
		if _, err := s.Next(b.Context()); err != nil || s.pending != nil {
			b.Fatal("config did not transfer", err)
		}
	})
	b.Run("overflow", func(b *testing.B) {
		c := streamClient(b.Context())
		first := logTestMessage(c.core.FSID, 1, logTestRawEntry(value))
		next := logTestMessage(c.core.FSID, 2, logTestRawEntry(value))
		for b.Loop() {
			s := &LogStream{client: c, ctx: b.Context(), source: c.core.Mon, cancel: func() {}, limit: 2 << 20, changed: make(chan struct{})}
			c.monWatches().log = s
			if err := c.handleLog(c.core.Mon, first); err != nil {
				b.Fatal(err)
			}
			if err := c.handleLog(c.core.Mon, next); err != nil || !errors.Is(s.terminal, ErrWatchOverflow) {
				b.Fatal("expected overflow", err, s.terminal)
			}
			slots := s.queue
			b.ReportMetric(float64(s.bufferedBytes), "charged-B")
			b.ReportMetric(float64(len(slots[0].batch.Entries[0].Message)), "live-text-B")
			if _, err := s.Next(b.Context()); err != nil || slots[0].batch.Entries != nil || s.bufferedBytes != 0 {
				b.Fatal("log slot retained after drain", err)
			}
		}
	})
	b.Run("bulk", func(b *testing.B) {
		m, err := command.CommandReplyFor(ceph.MgrCommandMessage, 1, ceph.Result{Data: []byte(value)}, 8<<20)
		if err != nil {
			b.Fatal(err)
		}
		for b.Loop() {
			result, err := command.CommandReply(m, 8<<20)
			if err != nil || len(result.Data) != size || &result.Data[0] == &m.Data[0] {
				b.Fatal("bulk output not owned", err)
			}
		}
	})
}
