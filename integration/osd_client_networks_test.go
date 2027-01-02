package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
)

// TestCephOSDClientNetworksIntegration fences a client that reaches two OSDs
// from different source IPs. It writes to and watches one object on each OSD,
// one connection from the cluster network and one from the public network.
// Both stock OSDs must list the watcher under the same address. A second
// client opens the second OSD first, so its address shows the other IP, the
// one that this OSD sees on that path. The address in the state of each client
// must be the one its OSDs list, and zero before its first OSD connection.
//
// An entry with the first client's nonce and that other IP, which a guess from
// the second connection would give, must refuse nothing. One blocklist entry
// for exactly the address in the first client's state must then refuse a write
// on both of its connections, and on the second OSD again after it is reopened,
// with the objects unchanged. The second client can still write on both paths.
//
// The IPs are compared as the OSDs report them, because the bridges of the
// host may translate the source address of the connection between networks.
//
// The writes after the entry name the map epoch that holds it, so each OSD
// applies that map before it admits them.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-client-networks
//ceph:cluster ip_family=6 osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-client-networks
//scenario:covers CLIENT to OSD
//scenario:covers Messenger/CephX
func TestCephOSDClientNetworksIntegration(t *testing.T) {
	admin, _, _, _ := replicatedPGFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	var routes []osdFixtureOracle
	for i := 0; len(routes) < 2; i++ {
		if i == 32 {
			t.Fatal("no two objects with different primaries")
		}
		route := replicatedPGNative(t, ctx, fmt.Sprintf("client-networks-%d", i)).Placement
		if len(routes) == 0 || route.ID != routes[0].ID {
			routes = append(routes, route)
		}
	}
	dump := osdRoleDump(t, ctx, admin)
	first, _ := dump.osd(int(routes[0].ID))
	second, _ := dump.osd(int(routes[1].ID))
	paths := &clientPaths{source: map[string]netip.Addr{}, used: map[string]netip.Addr{}}
	firstEndpoint, secondEndpoint := nativeV2Address(t, first.Public.Addrvec).Endpoint, nativeV2Address(t, second.Public.Addrvec).Endpoint
	paths.source[firstEndpoint.String()] = localAddressToward(t, nativeV2Address(t, first.Cluster.Addrvec).Endpoint.Addr())
	paths.source[secondEndpoint.String()] = localAddressToward(t, secondEndpoint.Addr())
	if paths.source[firstEndpoint.String()] == paths.source[secondEndpoint.String()] {
		t.Fatal("the fixture gives the client one network", paths.source)
	}

	options := integrationOptions(t)
	options.EnableOSD, options.OSDProfile = true, replicatedPGFixtureOSDProfile(t)
	options.DialContext = paths.dialer(options.DialContext)
	open := func(c *control.Client, route osdFixtureOracle) *osd.Connection {
		t.Helper()
		o, err := osd.Open(ctx, c, osd.Target{ID: route.ID, Address: route.Address})
		if err != nil {
			t.Fatal("open osd", route.ID, err)
		}
		return o
	}
	write := func(o *osd.Connection, route osdFixtureOracle, data string) error {
		_, err := o.Request(ctx, replicatedPGRequest(route, osd.Operation{Code: osd.WriteFull, Length: uint64(len(data)), Data: []byte(data)}))
		return err
	}
	adminOSD := []*osd.Connection{open(admin, routes[0]), open(admin, routes[1])}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		for i, route := range routes {
			_, err := adminOSD[i].Request(cleanup, replicatedPGRequest(route, osd.Operation{Code: osd.Delete}))
			var refused *osd.Error
			if err != nil && (!errors.As(err, &refused) || refused.Code != -2) {
				t.Error("remove", route.Name, err)
			}
		}
	})

	// watch returns the address under which the OSD of route lists c.
	watch := func(c *control.Client, o *osd.Connection, i int) ceph.Address {
		t.Helper()
		w, _, err := o.WatchObject(ctx, replicatedPGRequest(routes[i]), osd.WatchOptions{TimeoutSeconds: 60})
		if err != nil {
			t.Fatal("watch", routes[i].ID, err)
		}
		t.Cleanup(func() { cleanuptest.Close(w) })
		listed, err := adminOSD[i].Request(ctx, replicatedPGRequest(routes[i], osd.Operation{Code: osd.ListWatchers, ListWatchers: osd.ListWatchersInput{MaxOutputBytes: 4096}}))
		if err != nil || len(listed.Operations) != 1 {
			t.Fatal("watcher list", routes[i].ID, err)
		}
		for _, watcher := range listed.Operations[0].Watchers {
			if watcher.NameNumber == int64(c.Snapshot().GlobalID) && watcher.Cookie == w.Cookie() {
				return watcher.Address
			}
		}
		t.Fatal("client missing in the watcher list", routes[i].ID, listed.Operations[0].Watchers)
		return ceph.Address{}
	}
	dial := func() *control.Client {
		t.Helper()
		c, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cleanuptest.Close(c) })
		return c
	}

	client, other := dial(), dial()
	for _, c := range []*control.Client{client, other} {
		if state := c.Snapshot(); state.Address != (ceph.Address{}) || state.AddressNonce == 0 {
			t.Fatal("the state before the first OSD connection", state.AddressNonce, state.Address)
		}
	}
	var connections []*osd.Connection
	var seen []ceph.Address
	for i, route := range routes {
		o := open(client, route)
		connections = append(connections, o)
		if err := write(o, route, "before"); err != nil {
			t.Fatal("write before the entry", route.ID, err)
		}
		seen = append(seen, watch(client, o, i))
		if got := client.Snapshot().Address; got != seen[i] {
			t.Errorf("osd.%d sees %+v, the state has %+v", route.ID, seen[i], got)
		}
	}
	otherSecond := open(other, routes[1])
	otherAddress := watch(other, otherSecond, 1)
	t.Logf("sockets from %v and %v, the OSDs see %v, the other client is %v", paths.sourceUsed(firstEndpoint), paths.sourceUsed(secondEndpoint), seen, otherAddress)
	if got := other.Snapshot().Address; got != otherAddress {
		t.Errorf("osd.%d sees the other client as %+v, its state has %+v", routes[1].ID, otherAddress, got)
	}
	if seen[0].Nonce != client.Snapshot().AddressNonce || seen[0].Endpoint.Port() != 0 {
		t.Fatalf("the first OSD sees %+v, the client's nonce is %d", seen[0], client.Snapshot().AddressNonce)
	}
	if otherAddress.Endpoint.Addr() == seen[0].Endpoint.Addr() {
		t.Fatal("both OSDs see one source IP, so this proves nothing", seen[0], otherAddress)
	}
	if seen[1] != seen[0] {
		t.Errorf("the second OSD sees %+v, the first %+v", seen[1], seen[0])
	}

	type blocklistMap struct {
		Epoch     uint32            `json:"epoch"`
		Blocklist map[string]string `json:"blocklist"`
	}
	readBlocklist := func() blocklistMap {
		t.Helper()
		var m blocklistMap
		if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &m); err != nil || m.Blocklist == nil {
			t.Fatal("read blocklist", err)
		}
		return m
	}
	// Only remove entries added here. Unrelated addresses may already be fenced.
	block := func(entry string) func() {
		t.Helper()
		before := readBlocklist()
		if _, exists := before.Blocklist[entry]; exists {
			t.Fatal("address already fenced", entry)
		}
		adminCommand(t, ctx, admin, map[string]any{"prefix": "osd blocklist", "blocklistop": "add", "addr": entry})
		remove := sync.OnceFunc(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			adminCommand(t, cleanup, admin, map[string]any{"prefix": "osd blocklist", "blocklistop": "rm", "addr": entry})
		})
		t.Cleanup(remove)
		fenced := readBlocklist()
		if fenced.Epoch <= before.Epoch || fenced.Blocklist[entry] == "" {
			t.Fatal("new map lacks the owned entry", entry, fenced)
		}
		for i := range routes {
			routes[i].Epoch = fenced.Epoch
		}
		return remove
	}
	guess := client.Snapshot().Address
	guess.Endpoint = otherAddress.Endpoint
	unblock := block(blocklistAddress(guess))
	for i, route := range routes {
		if err := write(connections[i], route, "before"); err != nil {
			t.Errorf("osd.%d refused a write for an entry of another IP: %v", route.ID, err)
		}
	}
	unblock()
	block(blocklistAddress(client.Snapshot().Address))
	refused := func(o *osd.Connection, route osdFixtureOracle, when string) {
		t.Helper()
		var code *osd.Error
		if err := write(o, route, "after"); !errors.As(err, &code) || code.Code != osd.Blocklisted {
			t.Errorf("osd.%d answered a write %s with %v, want %d", route.ID, when, err, osd.Blocklisted)
		}
	}
	refused(connections[0], routes[0], "from the first network")
	refused(connections[1], routes[1], "from the second network")
	if err := connections[1].Close(); err != nil {
		t.Fatal(err)
	}
	refused(open(client, routes[1]), routes[1], "on a reopened connection")

	otherConnections := []*osd.Connection{open(other, routes[0]), otherSecond}
	for i, route := range routes {
		read, err := adminOSD[i].Request(ctx, replicatedPGRequest(route, osd.Operation{Code: osd.Read, Length: 64}))
		if err != nil || len(read.Operations) != 1 || string(read.Operations[0].Data) != "before" {
			t.Errorf("osd.%d does not hold the data from before the refused writes: %v", route.ID, err)
		}
		if err := write(otherConnections[i], route, "other client"); err != nil {
			t.Error("the other client on the same path", route.ID, err)
		}
	}
}

// blocklistAddress is the entry of the osd blocklist command for exactly a,
// which is also how an MDS lists the address of a session.
func blocklistAddress(a ceph.Address) string {
	return a.Endpoint.String() + "/" + strconv.FormatUint(uint64(a.Nonce), 10)
}

// clientPaths dials chosen endpoints from chosen local addresses.
type clientPaths struct {
	source map[string]netip.Addr // by endpoint, fixed before the first dial

	mu   sync.Mutex
	used map[string]netip.Addr // by endpoint
}

func (p *clientPaths) dialer(other func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		source, ok := p.source[endpoint]
		if !ok {
			return other(ctx, network, endpoint)
		}
		dialer := net.Dialer{LocalAddr: net.TCPAddrFromAddrPort(netip.AddrPortFrom(source, 0))}
		conn, err := dialer.DialContext(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		p.used[endpoint] = conn.LocalAddr().(*net.TCPAddr).AddrPort().Addr().Unmap()
		return conn, nil
	}
}

func (p *clientPaths) sourceUsed(endpoint netip.AddrPort) netip.Addr {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.used[endpoint.String()]
}

// localAddressToward returns this container's address on the subnet of remote.
func localAddressToward(t *testing.T, remote netip.Addr) netip.Addr {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range addrs {
		if p, err := netip.ParsePrefix(a.String()); err == nil && p.Contains(remote) {
			return p.Addr()
		}
	}
	t.Fatal("no directly connected subnet for", remote)
	return netip.Addr{}
}
