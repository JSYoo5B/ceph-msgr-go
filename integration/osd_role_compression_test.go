package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TestCephOSDRoleCompressionIntegration boots a fresh Go OSD for each
// setting. For each initiator, compare the front and back heartbeat identity and
// stock messenger dump with COMPRESSION_DONE and the preamble flag of
// a complete, decoded MOSDPing above the default threshold in each direction.
// On a separate cluster session, check a MON-sourced map
// share and its transport acknowledgement in the same generation.
//
//spec:live Compression
//scenario:row osd-role.aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolecompression key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-peering
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated boots and purges extra OSD identities and sets and removes the stock OSD compression mode
func TestCephOSDRoleCompressionIntegration(t *testing.T) {
	fixture := requireOSDReplicaFixture(t)
	for _, want := range []messenger.Compression{messenger.CompressionNone, messenger.CompressionSnappy, messenger.CompressionZstd} {
		if !t.Run(fmt.Sprintf("method-%d", want), func(t *testing.T) {
			runOSDReplica(t, fixture, &osdHeartbeatProbe{want: want, servers: make(map[osd.HeartbeatChannel]*heartbeatServer)})
		}) {
			return
		}
	}
}

type osdHeartbeatProbe struct {
	want                        messenger.Compression
	dial, accept, clusterAccept compressionTap
	servers                     map[osd.HeartbeatChannel]*heartbeatServer
}

type heartbeatTapListener struct {
	net.Listener
	tap *compressionTap
}

func (l heartbeatTapListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return l.tap.record(c, c.RemoteAddr().String()), nil
}

func heartbeatCommand(t *testing.T, ctx context.Context, command string, out any) {
	t.Helper()
	var zero int32
	r := nativeOSDCommand(t, ctx, osdCommandNativeInput{OSD: &zero, Command: command, Timeout: 10})
	if r.Code != 0 {
		t.Fatalf("stock OSD %s: %d %s", command, r.Code, r.Message)
	}
	if err := json.Unmarshal(r.Data, out); err != nil {
		t.Fatal(command, err)
	}
}

func (p *osdHeartbeatProbe) offer() messenger.Compression {
	if p.want == messenger.CompressionNone {
		return messenger.CompressionSnappy
	}
	return p.want
}
func (p *osdHeartbeatProbe) algorithm() string {
	switch p.want {
	case messenger.CompressionZstd:
		return "zstd"
	case messenger.CompressionSnappy:
		return "snappy"
	default:
		return "UNCOMPRESSED"
	}
}

func waitOSDCompressionForce(t *testing.T, ctx context.Context, algorithm string) {
	until, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	for {
		var config map[string]string
		heartbeatCommand(t, until, `{"prefix":"config get","var":"ms_osd_compress_mode","format":"json"}`, &config)
		var methods map[string]string
		heartbeatCommand(t, until, `{"prefix":"config get","var":"ms_osd_compression_algorithm","format":"json"}`, &methods)
		if config["ms_osd_compress_mode"] == "force" && methods["ms_osd_compression_algorithm"] == algorithm {
			return
		}
		sleepUntil(t, until, time.Now().Add(200*time.Millisecond))
	}
}

func (p *osdHeartbeatProbe) verify(t *testing.T, ctx context.Context, admin *control.Client, d *osd.Daemon, id int, fsid [16]byte, self ceph.Address) {
	for _, channel := range []osd.HeartbeatChannel{osd.HeartbeatFront, osd.HeartbeatBack} {
		h := p.servers[channel]
		name := "hb_front"
		if channel == osd.HeartbeatBack {
			name = "hb_back"
		}
		h.until(t, time.Minute, "stock heartbeat", func() bool { return h.pings > 0 })
		h.mu.Lock()
		accepted := h.sessions[len(h.sessions)-1]
		h.mu.Unlock()
		p.check(t, ctx, id, name+"_client", accepted, p.accept.connections(), accepted.Remote.String(), true)
		dump := osdRoleDump(t, ctx, admin)
		stock, _ := dump.osd(0)
		local, _ := dump.osd(id)
		addrs := stock.HBFront.Addrvec
		if channel == osd.HeartbeatBack {
			addrs = stock.HBBack.Addrvec
		}
		target := nativeV2Address(t, addrs)
		s, err := d.DialHeartbeat(ctx, channel, 0, target, []ceph.Address{self})
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(s)
		ping := cephosd.OSDPing{FSID: fsid, MapEpoch: dump.Epoch, Op: cephosd.OSDPingPing, PingStamp: ceph.UTime{Seconds: uint32(time.Now().Unix())}, UpFrom: local.UpFrom, MonoPingStamp: cephosd.Span{Seconds: 1}, MonoSendStamp: cephosd.Span{Seconds: 1}, DeltaUB: &cephosd.Span{}, Padding: osd.HeartbeatPadding(2000)}
		if reply := pingOSD(t, ctx, s, ping, 1)[0]; reply.Op != cephosd.OSDPingReply || reply.PingStamp != ping.PingStamp {
			t.Fatal("heartbeat reply mismatch")
		}
		p.check(t, ctx, id, name+"_server", s.Identity(), p.dial.connections(), target.Endpoint.String(), false)
	}
}

func (p *osdHeartbeatProbe) check(t *testing.T, ctx context.Context, id int, name string, identity osd.HeartbeatIdentity, conns []compressionTapped, endpoint string, accepted bool) {
	t.Helper()
	enabled := p.want != messenger.CompressionNone
	if identity.Compression != p.want {
		t.Fatalf("%s identity method %d, want %d", name, identity.Compression, p.want)
	}
	for _, c := range conns {
		if c.closed || c.endpoint != endpoint {
			continue
		}
		if accepted {
			c.out, c.in = c.in, c.out
		}
		x := readCompressionExchange(c.out, c.in)
		if !x.request || x.requestEnabled != (!accepted || enabled) ||
			x.requestEnabled && !slices.Contains(x.requestMethods, uint32(p.offer())) ||
			!x.done || x.doneEnabled != enabled || x.doneMethod != uint32(p.want) {
			t.Fatalf("%s negotiation %v", name, x)
		}
		for direction, messages := range map[string][]compressionMessage{"requester": x.messagesOut, "responder": x.messagesIn} {
			i := slices.IndexFunc(messages, func(m compressionMessage) bool {
				return m.kind == ceph.OSDPingMessage && m.negotiated && m.logical >= 1024 && m.compressed == enabled
			})
			if i < 0 {
				t.Fatalf("%s %s missing heartbeat: %+v (%v, %v)", name, direction, messages, x.outEnd, x.inEnd)
			}
			t.Logf("%s %s method=%d MOSDPing logical=%d compressed=%t", name, direction, x.doneMethod, messages[i].logical, messages[i].compressed)
		}
		p.dump(t, ctx, id, name, identity.Target)
		return
	}
	t.Fatal("missing heartbeat capture", name)
}

func (p *osdHeartbeatProbe) dump(t *testing.T, ctx context.Context, id int, name string, target ceph.Address) {
	type connection struct {
		Peer struct {
			ID   int
			Type string
			Addr struct{ Addrvec []nativeMgrAddress }
		}
		Protocol struct {
			V2 struct{ Compression struct{ Rx, Tx string } }
		}
	}
	var dump struct {
		Messenger struct {
			Connections []struct {
				Async connection `json:"async_connection"`
			}
			Anon []connection `json:"anon_conns"`
		}
	}
	heartbeatCommand(t, ctx, fmt.Sprintf(`{"prefix":"messenger dump","msgr":%q,"format":"json"}`, name), &dump)
	all := dump.Messenger.Anon
	for _, c := range dump.Messenger.Connections {
		all = append(all, c.Async)
	}
	want := p.algorithm()
	for _, c := range all {
		method := c.Protocol.V2.Compression
		// The stock dialer reports peer ID -1. Match its destination
		// to the exact address and nonce the Go listener accepted.
		match := c.Peer.ID == id
		if name == "hb_front_client" || name == "hb_back_client" {
			match = sameOSDAddresses(c.Peer.Addr.Addrvec, []ceph.Address{target})
		}
		if c.Peer.Type == "osd" && match && method.Rx == want && method.Tx == want {
			t.Logf("%s stock rx=%s tx=%s", name, method.Rx, method.Tx)
			return
		}
	}
	t.Fatalf("%s missing %s for osd.%d: %+v", name, want, id, all)
}

// Share already published maps. The ACK proves transport delivery only.
func (p *osdHeartbeatProbe) verifyCluster(t *testing.T, parent context.Context, admin *control.Client, cluster *osd.Cluster, fsid ceph.FSID) {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	dump := osdRoleDump(t, ctx, admin)
	stock, _ := dump.osd(0)
	addrs := nativeOSDAddresses(t, stock.Cluster.Addrvec)
	peer, err := cluster.Dial(ctx, addrs)
	if err != nil {
		t.Fatal(err)
	}
	id := peer.Identity()
	if peer.State().Compression != p.want {
		t.Fatal("cluster negotiation", peer.State())
	}
	// A subscription can start after the first retained epoch. Request
	// one full map explicitly rather than assuming contiguous history.
	blob := adminCommand(t, ctx, admin, map[string]any{"prefix": "osd getmap", "epoch": dump.Epoch})
	share := osd.MapShare{FSID: fsid, OldestMap: dump.Epoch, NewestMap: dump.Epoch, FullMaps: []cephmaps.OSDBlob{{Epoch: dump.Epoch, Data: blob}}}
	sent, err := peer.Send(ctx, id.Generation, osd.ClusterOutbound{MapShare: &share})
	if err != nil {
		t.Fatal(err)
	}
	if err := sent.Result(ctx); err != nil || sent.AcknowledgedIn() != id.Generation {
		t.Fatal("cluster map ACK", err, peer.State())
	}
	// Dial may reuse the stock connection established during boot.
	// Only osd.0 is admitted on this cluster listener. Attribute the
	// outgoing share to the requester or responder that actually sent it.
	conns := p.clusterAccept.connections()
	if id.Dialed {
		conns = p.dial.connections()
	}
	target := nativeV2Address(t, stock.Cluster.Addrvec)
	for _, c := range conns {
		if c.closed || (id.Dialed && c.endpoint != target.Endpoint.String()) {
			continue
		}
		if !id.Dialed {
			c.out, c.in = c.in, c.out
		}
		x := readCompressionExchange(c.out, c.in)
		enabled := p.want != messenger.CompressionNone
		messages := x.messagesOut
		if !id.Dialed {
			messages = x.messagesIn
		}
		for _, m := range messages {
			if m.kind == ceph.OSDMapMessage && m.negotiated && m.logical >= 1024 && m.compressed == enabled {
				if !x.request || x.requestEnabled != (id.Dialed || enabled) || (x.requestEnabled && !slices.Contains(x.requestMethods, uint32(p.offer()))) || !x.done || x.doneEnabled != enabled || x.doneMethod != uint32(p.want) {
					t.Fatal("cluster negotiation", x)
				}
				t.Logf("cluster method=%d MOSDMap logical=%d compressed=%t acknowledged dialed=%t", x.doneMethod, m.logical, m.compressed, id.Dialed)
				return
			}
		}

	}
	t.Fatal("missing cluster map on the live connection", id.Dialed)
}
