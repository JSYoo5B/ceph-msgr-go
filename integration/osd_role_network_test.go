package integration_test

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephOSDRoleNetworkIntegration boots a Go replica on two IPv6
// bridges. The stock map and the TCP endpoints must agree about which
// subnet carries each messenger. A public-only librados client gets a
// command reply. The stock primary receives a query notification over
// the cluster bridge. Both heartbeat listeners must answer stock pings.
//
//spec:live OSD daemon control and heartbeat
//spec:live OSD daemon peering and replication messages
//scenario:row osd-role.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolenetwork key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-network,osd-role-peering
//scenario:covers Daemon-to-daemon
//scenario:covers Messenger/CephX
//fixture:isolated boots an extra OSD on two bridges and places an owned PG on it
func TestCephOSDRoleNetworkIntegration(t *testing.T) {
	runReplicaScenario(t, replicaNetwork)
}

type osdSplitNetwork struct {
	public, cluster netip.Prefix
	primary         ceph.Address
	servers         map[osd.HeartbeatChannel]*heartbeatServer
}

func newOSDSplitNetwork(t *testing.T, before nativeOSDRoleDump, local netip.Addr) *osdSplitNetwork {
	t.Helper()
	stock, _ := before.osd(0)
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	subnet := func(remote netip.Addr) netip.Prefix {
		for _, a := range addrs {
			p, err := netip.ParsePrefix(a.String())
			if err == nil && p.Addr().Is6() && !p.Addr().Is4In6() && p.Contains(remote) {
				return p
			}
		}
		t.Fatalf("no directly connected IPv6 subnet for %s", remote)
		return netip.Prefix{}
	}
	primary := nativeV2Address(t, stock.Cluster.Addrvec)
	pub := subnet(nativeV2Address(t, stock.Public.Addrvec).Endpoint.Addr())
	cluster := subnet(primary.Endpoint.Addr())
	front := nativeV2Address(t, stock.HBFront.Addrvec).Endpoint.Addr()
	back := nativeV2Address(t, stock.HBBack.Addrvec).Endpoint.Addr()
	if !splitOSDRoutes(pub, cluster, local, front, back) {
		t.Fatalf("stock OSD front/back and MON route do not match separate IPv6 networks: %+v %v %v %v", stock, local, pub, cluster)
	}
	return &osdSplitNetwork{public: pub, cluster: cluster, primary: primary, servers: make(map[osd.HeartbeatChannel]*heartbeatServer)}
}

func splitOSDRoutes(public, cluster netip.Prefix, monLocal, front, back netip.Addr) bool {
	return !public.Overlaps(cluster) && public.Addr() == monLocal && public.Contains(front) && cluster.Contains(back)
}

func TestSplitOSDRoutes(t *testing.T) {
	public := netip.MustParsePrefix("2001:db8:1::5/64")
	cluster := netip.MustParsePrefix("2001:db8:2::5/64")
	front, back := public.Addr().Next(), cluster.Addr().Next()
	if !splitOSDRoutes(public, cluster, public.Addr(), front, back) {
		t.Fatal("distinct routes refused")
	}
	if splitOSDRoutes(public, cluster, public.Addr(), back, front) || splitOSDRoutes(public, cluster, cluster.Addr(), front, back) ||
		splitOSDRoutes(public, netip.MustParsePrefix("2001:db8::5/32"), public.Addr(), front, back) {
		t.Fatal("accepted swapped heartbeats, wrong MON route or overlapping subnets")
	}
}

// requireListeners checks the map independently of the addresses that
// the consumer supplied when binding and advertising the four sockets.
func (n *osdSplitNetwork) requireListeners(t *testing.T, ctx context.Context, admin *control.Client, id int, public, cluster, front, back ceph.Address) {
	t.Helper()
	dump := osdRoleDump(t, ctx, admin)
	self, ok := dump.osd(id)
	if !ok || self.Up != 1 || nativeV2Address(t, self.Public.Addrvec) != public ||
		nativeV2Address(t, self.Cluster.Addrvec) != cluster ||
		nativeV2Address(t, self.HBFront.Addrvec) != front ||
		nativeV2Address(t, self.HBBack.Addrvec) != back ||
		public.Endpoint.Addr() != n.public.Addr() || front.Endpoint.Addr() != n.public.Addr() ||
		cluster.Endpoint.Addr() != n.cluster.Addr() || back.Endpoint.Addr() != n.cluster.Addr() {
		t.Fatalf("boot addresses differ from listener endpoints: %+v", self)
	}
	stock, _ := dump.osd(0)
	for _, ch := range []osd.HeartbeatChannel{osd.HeartbeatFront, osd.HeartbeatBack} {
		h := n.servers[ch]
		if h == nil {
			t.Fatalf("missing %s server", ch)
		}
		dst, src := front, nativeV2Address(t, stock.HBFront.Addrvec)
		if ch == osd.HeartbeatBack {
			dst, src = back, nativeV2Address(t, stock.HBBack.Addrvec)
		}
		h.until(t, time.Minute, "stock heartbeat", func() bool { return h.pings > 0 })
		h.mu.Lock()
		sessions := slices.Clone(h.sessions)
		h.mu.Unlock()
		for _, s := range sessions {
			if s.Channel != ch || s.Target != dst || s.Local != dst.Endpoint || s.Remote.Addr() != src.Endpoint.Addr() {
				t.Fatalf("wrong %s heartbeat endpoints %+v", ch, s)
			}
			t.Logf("%s heartbeat %v -> %v", ch, s.Remote, s.Local)
		}
	}
}

func (n *osdSplitNetwork) peer(t *testing.T, ctx context.Context, admin *control.Client, id int, pool int64, peers *osd.Cluster, cluster ceph.Address, info, past []byte, store *osdMapStore) {
	t.Helper()
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pg-upmap", "pgid": fmt.Sprintf("%d.0", pool), "id": []int{0, id}})
	wait, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	p, err := peers.Accept(wait)
	if err != nil {
		t.Fatal("primary", err, peers.State())
	}
	for {
		m, err := p.Next(wait)
		if err != nil {
			t.Fatal("PG query", err)
		}
		q := m.Query
		if q == nil {
			continue
		}
		if q.PG.PG != (ceph.PGID{Pool: uint64(pool)}) || q.PG.Shard != -1 || q.Query.Type != cephosd.PGQueryInfo {
			t.Fatalf("unexpected query %+v", q)
		}
		empty, err := emptyPGInfo(info, q.PG.PG)
		if err != nil {
			t.Fatal(err)
		}
		sent, err := m.ReplyQueryNotify(wait, osd.QueryNotifyResponse{EpochSent: max(store.newest(), q.Query.EpochSent), Info: empty, PastIntervals: past, PGFeatures: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := sent.Result(wait); err != nil {
			t.Fatal("PG notify ack", err)
		}
		t.Logf("PG query from %v to %v, notify acknowledged", n.primary, cluster)
		return
	}
}

func osdNetworkCommand(t *testing.T, ctx context.Context, dir string, id int, clients *osd.PeerListener) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 80*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- testcluster.RequestControl(wait, dir, "osd-network-client", "osd-network-client-completed", strconv.Itoa(id))
		cancel()
	}()
	s, err := clients.Accept(wait)
	if err != nil {
		t.Fatal("public client", err, clients.State(), <-done)
	}
	cmd, err := s.Next(wait)
	if err != nil || cmd.Command == nil || !slices.Equal(cmd.Command.Command, []string{`{"prefix":"version"}`}) {
		t.Fatal("stock version command", err)
	}
	if err := cmd.Command.Reply(wait, 0, "", []byte("network-reply")); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	t.Logf("librados command %v -> %v", s.Identity().Remote, s.Identity().Local)
}
