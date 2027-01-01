package osd

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"sync"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// OSD cluster sessions between two Go OSDs: osd.3 accepts on its cluster
// listener and osd.7 dials it. Each daemon's OSD service ticket is sealed
// with rotating secret 5, which the other holds.

type clusterPair struct {
	methods        []messenger.Compression
	mode           messenger.ConnectionMode
	server, client *Daemon
	serverCluster  *Cluster
	clientCluster  *Cluster
	serverAddress  []ceph.Address
	clientAddress  []ceph.Address

	mu       sync.Mutex
	admitted []ClusterIdentity
}

func (p *clusterPair) authorize(_ context.Context, id ClusterIdentity) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.admitted = append(p.admitted, id.clone())
	return nil
}

func (p *clusterPair) seen() []ClusterIdentity {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.admitted)
}

func newClusterPair(t *testing.T, methods ...messenger.Compression) *clusterPair {
	t.Helper()
	p := &clusterPair{server: dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3", methods...), methods: methods}
	if len(methods) > 0 {
		p.mode = messenger.CRCMode
	}
	if _, err := p.server.WaitRotatingKeys(daemontest.Bounded(t), 0); err != nil {
		t.Fatal(err)
	}
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p.serverAddress = []ceph.Address{{Type: 2, Nonce: 33, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}
	p.serverCluster, err = p.server.Cluster(ClusterOptions{ConnectionMode: p.mode, Listener: bound, Addresses: p.serverAddress, Authorize: p.authorize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.serverCluster.Close() })
	p.clientAddress = []ceph.Address{daemontest.UnusedAddress(t, 77)}
	p.startClient(t)
	return p
}

// startClient starts a new instance of osd.7 at the same cluster address:
// a new daemon and cluster, so a new client cookie.
func (p *clusterPair) startClient(t *testing.T) {
	t.Helper()
	p.client = dialTestOSDDaemon(t, newFakeOSDMon(t, "7", "7"), "7", p.methods...)
	c, err := p.client.Cluster(ClusterOptions{ConnectionMode: p.mode, Addresses: p.clientAddress, Authorize: p.authorize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	p.clientCluster = c
}

// connect dials osd.3 from osd.7 and returns both ends.
func (p *clusterPair) connect(t *testing.T) (client, server *ClusterPeer) {
	t.Helper()
	client, err := p.clientCluster.Dial(daemontest.Bounded(t), p.serverAddress)
	if err != nil {
		t.Fatal(err)
	}
	server, err = p.serverCluster.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

func TestClusterCompression(t *testing.T) {
	pair := newClusterPair(t, messenger.CompressionSnappy)
	client, server := pair.connect(t)
	for _, peer := range []*ClusterPeer{client, server} {
		if got := peer.State().Compression; got != messenger.CompressionSnappy {
			t.Fatalf("cluster method %d", got)
		}
	}
}

var testClusterPG = cephosd.SPGID{PG: ceph.PGID{Pool: 2, Seed: 5}, Shard: -1}

func testLease(epoch uint32) ClusterOutbound {
	return ClusterOutbound{Lease: &cephosd.OSDPGLease{Epoch: epoch, PG: testClusterPG,
		Lease: cephosd.PGLease{ReadableUntil: cephosd.Span{Seconds: 9}, ReadableUntilUB: cephosd.Span{Seconds: 10}, Interval: cephosd.Span{Seconds: 8}}}}
}

func nextCluster(t *testing.T, p *ClusterPeer) *ClusterMessage {
	t.Helper()
	m, err := p.Next(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

//spec:unit OSD daemon peering and replication messages
func TestOSDClusterSessionsIdentifyAuthorizeAndExchange(t *testing.T) {
	p := newClusterPair(t)
	client, server := p.connect(t)

	// Authorize saw the dialed session (osd.7's view of osd.3) and the
	// accepted one, both before use (Generation 0).
	seen := p.seen()
	if len(seen) != 2 {
		t.Fatal("authorizations", seen)
	}
	for _, id := range seen {
		if id.Generation != 0 || id.Features&policy.OSDClusterFeatures != policy.OSDClusterFeatures && id.Features != 0 {
			t.Fatal("authorized identity", id)
		}
	}
	dialed, accepted := client.Identity(), server.Identity()
	if !dialed.Dialed || dialed.PeerID != 3 || dialed.IdentityBound || dialed.Entity != "" || dialed.Generation != 1 ||
		dialed.Features != policy.OSDClusterFeatures || !slices.Equal(dialed.Addresses, p.serverAddress) {
		t.Fatalf("dialed identity %+v", dialed)
	}
	if accepted.Dialed || accepted.PeerID != 7 || !accepted.IdentityBound || accepted.Entity != "osd.7" || accepted.SecretID != 5 ||
		accepted.Generation != 1 || accepted.PeerRestarted || accepted.Features != policy.OSDClusterFeatures ||
		!slices.Equal(accepted.Addresses, p.clientAddress) {
		t.Fatalf("accepted identity %+v", accepted)
	}
	// The negotiated mask carries OSD_REPOP_MLCOD (16), which a stock
	// primary asserts before it builds an MOSDRepOp.
	if accepted.Features&(1<<16) == 0 || accepted.Features&(1<<46) == 0 || accepted.Features&(1<<50) == 0 {
		t.Fatalf("cluster features %#x", accepted.Features)
	}
	// Dial returns the existing peer.
	again, err := p.clientCluster.Dial(daemontest.Bounded(t), p.serverAddress)
	if err != nil || again != client {
		t.Fatal("second Dial", again, err)
	}

	// A lease delivered decoded, answered once in its generation.
	s, err := client.Send(daemontest.Bounded(t), 1, testLease(12))
	if err != nil {
		t.Fatal(err)
	}
	in := nextCluster(t, server)
	if in.Lease == nil || in.Type != ceph.OSDPGLeaseMessage || in.Generation != 1 || in.Lease.Epoch != 12 || in.Lease.PG != testClusterPG {
		t.Fatalf("lease %+v", in)
	}
	if err := s.Result(daemontest.Bounded(t)); err != nil {
		t.Fatal("lease send", err)
	}
	if got, _ := s.WrittenIn(); !slices.Equal(got, []uint64{1}) || s.AcknowledgedIn() != 1 || s.Generation() != 1 {
		t.Fatal("lease outcome", got, s.AcknowledgedIn())
	}
	if _, err := in.ReplyRepOp(daemontest.Bounded(t), RepOpResponse{From: ceph.PGShard{OSD: 3, Shard: -1}, Result: 0, MapEpoch: 12, AckType: cephosd.OSDFlagOnDisk, LastCompleteOnDisk: ceph.EVersion{}}); !errors.Is(err, ErrClusterNotRequest) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("a lease answered as a repop", err)
	}
	ack, err := in.AckLease(daemontest.Bounded(t), 13, -1, cephosd.PGLeaseAck{ReadableUntilUB: cephosd.Span{Seconds: 10}})
	if err != nil {
		t.Fatal(err)
	}
	copied := *in
	if _, err := copied.AckLease(daemontest.Bounded(t), 13, -1, cephosd.PGLeaseAck{}); !errors.Is(err, ErrClusterReplyDuplicate) {
		t.Fatal("second lease ack", err)
	}
	out := nextCluster(t, client)
	if out.LeaseAck == nil || out.LeaseAck.Epoch != 13 || out.LeaseAck.PG != testClusterPG || out.LeaseAck.LeaseAck.ReadableUntilUB.Seconds != 10 {
		t.Fatalf("lease ack %+v", out)
	}
	if err := ack.Result(daemontest.Bounded(t)); err != nil {
		t.Fatal(err)
	}

	// A replication op is answered with the correlation of the request.
	op := cephosd.OSDRepOp{TID: 41, MapEpoch: 12, MinEpoch: 11, ReqID: cephosd.OSDReqID{NameType: 8, NameNum: 4100, TID: 3}, PG: cephosd.SPGID{PG: testClusterPG.PG, Shard: -1},
		Object: cephosd.HObject{Name: "obj", Hash: 5, Pool: 2}, AcksWanted: cephosd.OSDFlagOnDisk, Version: ceph.EVersion{Version: 1, Epoch: 12},
		PGStats: []byte{30, 22, 0, 0, 0, 0}, NewTempObject: []byte{4, 3, 0, 0, 0, 0}, DiscardTempObject: []byte{4, 3, 0, 0, 0, 0},
		From: ceph.PGShard{OSD: 7, Shard: -1}, Data: []byte("transaction")}
	if _, err := client.Send(daemontest.Bounded(t), 1, ClusterOutbound{RepOp: &op}); err != nil {
		t.Fatal(err)
	}
	in = nextCluster(t, server)
	if in.RepOp == nil || in.Transaction != 41 || in.RepOp.TID != 41 || string(in.RepOp.Data) != "transaction" {
		t.Fatalf("repop %+v", in)
	}
	if _, err := in.ReplyRepOp(daemontest.Bounded(t), RepOpResponse{From: ceph.PGShard{OSD: 3, Shard: -1}, Result: 0, MapEpoch: 12, AckType: cephosd.OSDFlagOnDisk, LastCompleteOnDisk: ceph.EVersion{Version: 1, Epoch: 12}}); err != nil {
		t.Fatal(err)
	}
	out = nextCluster(t, client)
	if r := out.RepOpReply; r == nil || out.Transaction != 41 || r.ReqID != op.ReqID || r.PG != op.PG || r.AckType != cephosd.OSDFlagOnDisk || r.From.OSD != 3 || r.MinEpoch != 11 {
		t.Fatalf("repop reply %+v", out)
	}

	// Exactly one field.
	if _, err := client.Send(daemontest.Bounded(t), 1, ClusterOutbound{}); !errors.Is(err, cephosd.ErrOSDPeerContent) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("empty outbound", err)
	}
	two := testLease(1)
	two.Raw = &presence.OutboundMessage{Type: 0x99}
	if _, err := client.Send(daemontest.Bounded(t), 1, two); !errors.Is(err, cephosd.ErrOSDPeerContent) {
		t.Fatal("two fields", err)
	}
	// A stale generation is refused before any write.
	if _, err := client.Send(daemontest.Bounded(t), 2, testLease(1)); !errors.Is(err, messenger.ErrStaleGeneration) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("stale generation", err)
	}
	// Other types are delivered raw.
	if _, err := client.Send(daemontest.Bounded(t), 1, ClusterOutbound{Raw: &presence.OutboundMessage{Type: 0x99, Version: 1, CompatVersion: 1, Front: []byte{1, 2}}}); err != nil {
		t.Fatal(err)
	}
	in = nextCluster(t, server)
	if in.Type != 0x99 || string(in.Front) != "\x01\x02" || in.Lease != nil || in.RepOp != nil {
		t.Fatalf("raw %+v", in)
	}
	if st := p.serverCluster.State(); st.Accepted != 1 || st.Peers != 1 || st.Refused+st.Failed != 0 {
		t.Fatalf("server state %+v", st)
	}
}

// A transport break resumes the session: the message queued across it is
// delivered once and the generation is kept.
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterSessionResumesWithoutDuplicates(t *testing.T) {
	p := newClusterPair(t)
	client, server := p.connect(t)
	for i := range uint32(3) {
		if _, err := client.Send(daemontest.Bounded(t), 1, testLease(i+1)); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			client.Break()
		}
	}
	for i := range uint32(3) {
		in := nextCluster(t, server)
		if in.Lease == nil || in.Lease.Epoch != i+1 || in.Generation != 1 {
			t.Fatalf("message %d after the break: %+v", i, in)
		}
	}
	last, err := client.Send(daemontest.Bounded(t), 1, testLease(4))
	if err != nil {
		t.Fatal(err)
	}
	if in := nextCluster(t, server); in.Lease == nil || in.Lease.Epoch != 4 {
		t.Fatalf("after the resumption %+v", in)
	}
	if err := last.Result(daemontest.Bounded(t)); err != nil {
		t.Fatal(err)
	}
	if s := client.State(); s.Generation != 1 || s.Closed {
		t.Fatalf("client after the break %+v", s)
	}
	if s := server.State(); s.Generation != 1 || s.Resets != 0 {
		t.Fatalf("server after the break %+v", s)
	}
}

// Start two independent clients at the same advertised address. Dial
// with the lower global sequence first so the replacement is not stale.
func newClusterRestartPair(t *testing.T) (*clusterPair, *Cluster) {
	t.Helper()
	p := newClusterPair(t)
	client, replacement := p.client, p.clientCluster
	p.startClient(t)
	if replacement.lossless.NextGlobalSeq() < p.clientCluster.lossless.NextGlobalSeq() {
		p.client, p.clientCluster, replacement = client, replacement, p.clientCluster
	}
	return p, replacement
}

// A new client cookie with a non-stale sequence continues the session.
// The same send handle is acknowledged in generation 2.
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterPeerRestartBeginsANewGeneration(t *testing.T) {
	p, replacement := newClusterRestartPair(t)
	client, server := p.connect(t)
	if _, err := client.Send(daemontest.Bounded(t), 1, testLease(1)); err != nil {
		t.Fatal(err)
	}
	nextCluster(t, server)
	_ = p.clientCluster.Close()
	if _, err := client.Send(daemontest.Bounded(t), 1, testLease(2)); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send on a closed cluster", err)
	}
	// osd.3 queues for osd.7 while it is down; its reconnects fail.
	carried, err := server.Send(daemontest.Bounded(t), 1, testLease(5))
	if err != nil {
		t.Fatal(err)
	}

	restarted, err := replacement.Dial(daemontest.Bounded(t), p.serverAddress)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-carried.Done():
	case <-daemontest.Bounded(t).Done():
		t.Fatal("the carried send has no outcome")
	}
	id := server.Identity()
	if id.Generation != 2 || !id.PeerRestarted || id.Entity != "osd.7" {
		t.Fatalf("identity after the restart %+v", id)
	}
	written, _ := carried.WrittenIn()
	if state, cause := carried.State(); state != messenger.SendAcknowledged {
		t.Fatal("carried outcome", state, cause)
	}
	in := nextCluster(t, restarted)
	if in.Lease == nil || in.Lease.Epoch != 5 || in.Generation != 1 {
		t.Fatalf("carried message %+v", in)
	}
	// It may have been written to the old instance's closing transport
	// (generation 1) before the fault was seen; that write stays
	// recorded.
	if carried.Generation() != 1 || carried.AcknowledgedIn() != 2 || !slices.Equal(written, []uint64{2}) && !slices.Equal(written, []uint64{1, 2}) {
		t.Fatal("carried outcome", written, carried.AcknowledgedIn())
	}
	if s := server.State(); s.Resets != 0 {
		t.Fatalf("carried across a reset %+v", s)
	}
	if _, err := server.Send(daemontest.Bounded(t), 1, testLease(6)); !errors.Is(err, messenger.ErrStaleGeneration) {
		t.Fatal("send for the replaced generation", err)
	}
	if _, err := server.Send(daemontest.Bounded(t), 2, testLease(7)); err != nil {
		t.Fatal(err)
	}
	for {
		in := nextCluster(t, restarted)
		if in.Lease != nil && in.Lease.Epoch == 7 {
			break
		}
	}
	// Delivery can precede the accept handler's accounting, which updates
	// the counters and finishes the handshake under one lock.
	st := awaitClusterState(t, p.serverCluster, func(s ClusterState) bool { return s.Handshakes == 0 })
	if st.Accepted != 1 || st.Continued != 1 || st.Peers != 1 {
		t.Fatalf("server state %+v", st)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.serverCluster.Accept(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("a continued peer was published", err)
	}
}

// A part-2 message the pinned encoder would not write is refused on
// receipt: not acknowledged, and the peer ends wrapping
// message.ErrFrame. The sender's handle is uncertain.
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterRefusesMalformedPeeringMessages(t *testing.T) {
	p := newClusterPair(t)
	client, server := p.connect(t)
	if _, err := client.Send(daemontest.Bounded(t), 1, testLease(1)); err != nil {
		t.Fatal(err)
	}
	bad, err := client.Send(daemontest.Bounded(t), 1, ClusterOutbound{Raw: &presence.OutboundMessage{Type: ceph.OSDPGLeaseMessage, Version: 2, CompatVersion: 1, Front: []byte{1}}})
	if err != nil {
		t.Fatal(err)
	}
	if in := nextCluster(t, server); in.Lease == nil {
		t.Fatalf("first message %+v", in)
	}
	_, err = server.Next(daemontest.Bounded(t))
	if !errors.Is(err, ErrPeerExpired) || !errors.Is(err, message.ErrFrame) || !errors.Is(err, cephosd.ErrOSDPeerVersion) {
		t.Fatal("refused message", err)
	}
	var unknown *messenger.OutcomeUnknownError
	if err := bad.Result(daemontest.Bounded(t)); !errors.As(err, &unknown) {
		t.Fatal("refused message outcome", err)
	}
}

//spec:unit OSD daemon peering and replication messages
func TestOSDClusterValidatesItsOptions(t *testing.T) {
	o := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
	v2 := []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:6800")}}
	v1 := []ceph.Address{{Type: 1, Endpoint: netip.MustParseAddrPort("127.0.0.1:6801")}}
	for name, options := range map[string]ClusterOptions{
		"no addresses": {},
		"no msgr2":     {Addresses: v1},
		"frame":        {Addresses: v2, MaxFrameSize: 512},
		"peers":        {Addresses: v2, MaxPeers: -1},
		"pending":      {Addresses: v2, MaxPeers: 1, MaxPendingPeers: 2},
		"queue":        {Addresses: v2, MaxQueuedMessages: 1 << 20},
		"keepalive":    {Addresses: v2, KeepaliveInterval: 1e9, KeepaliveTimeout: 1e9},
		"mode":         {Addresses: v2, ConnectionMode: 9},
	} {
		bound, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		options.Listener = bound
		if _, err := o.Cluster(options); err == nil {
			t.Fatal(name, "accepted")
		}
		if _, err := bound.Accept(); err == nil {
			t.Fatal(name, "left the listener open")
		}
	}
}

// rawStructure is a complete encoded structure of version/compat.
func rawStructure(version, compat uint8, payload ...byte) []byte {
	return append([]byte{version, compat, byte(len(payload)), 0, 0, 0}, payload...)
}

// Each reply helper answers the request as Next received it: editing the
// delivered message's exported correlation fields and generation, or
// replacing its decoded pointer with another family's, changes neither
// what a reply answers nor which helper may answer it, and a copy made
// after the edits answers the original request too.
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterRepliesUseTheReceivedCorrelation(t *testing.T) {
	p := newClusterPair(t)
	client, server := p.connect(t)
	pg := testClusterPG.PG
	reqID := cephosd.OSDReqID{NameType: 8, NameNum: 4100, TID: 3}
	for _, c := range []struct {
		name    string
		request ClusterOutbound
		// edit rewrites the correlation fields of the delivered message.
		edit func(in *ClusterMessage)
		// wrong is a helper of another family (or query type), refused.
		wrong func(in *ClusterMessage) error
		reply func(in *ClusterMessage) error
		check func(out *ClusterMessage) bool
	}{{
		name: "repop",
		request: ClusterOutbound{RepOp: &cephosd.OSDRepOp{TID: 41, MapEpoch: 12, MinEpoch: 11, ReqID: reqID, PG: cephosd.SPGID{PG: pg, Shard: -1},
			Object: cephosd.HObject{Name: "obj", Hash: 5, Pool: 2}, AcksWanted: cephosd.OSDFlagOnDisk, PGStats: rawStructure(30, 22),
			NewTempObject: rawStructure(4, 3), DiscardTempObject: rawStructure(4, 3), From: ceph.PGShard{OSD: 7, Shard: -1}}},
		edit: func(in *ClusterMessage) {
			in.RepOp.TID, in.RepOp.ReqID.TID, in.RepOp.MinEpoch, in.RepOp.PG.PG.Seed, in.RepOp.From.Shard = 99, 88, 1, 77, 4
		},
		wrong: func(in *ClusterMessage) error {
			_, err := in.ReplyUpdateLogMissing(daemontest.Bounded(t), 0, ceph.EVersion{})
			return err
		},
		reply: func(in *ClusterMessage) error {
			_, err := in.ReplyRepOp(daemontest.Bounded(t), RepOpResponse{From: ceph.PGShard{OSD: 3, Shard: -1}, Result: 0, MapEpoch: 12, AckType: cephosd.OSDFlagOnDisk, LastCompleteOnDisk: ceph.EVersion{Version: 1, Epoch: 12}})
			return err
		},
		check: func(out *ClusterMessage) bool {
			r := out.RepOpReply
			return r != nil && out.Transaction == 41 && r.TID == 41 && r.ReqID == reqID && r.MinEpoch == 11 && r.PG == cephosd.SPGID{PG: pg, Shard: -1}
		},
	}, {
		name: "update-log-missing",
		request: ClusterOutbound{UpdateLogMissing: &cephosd.OSDPGUpdateLogMissing{MapEpoch: 54, PG: cephosd.SPGID{PG: pg, Shard: 1}, From: 0, RepTID: 0x55aa,
			Entries: [][]byte{rawStructure(15, 4, 1)}, MinEpoch: 52}},
		edit: func(in *ClusterMessage) {
			u := in.UpdateLogMissing
			u.MapEpoch, u.From, u.RepTID, u.MinEpoch, u.PG.PG.Pool = 1, 3, 9, 1, 9
		},
		wrong: func(in *ClusterMessage) error {
			_, err := in.ReplyRepOp(daemontest.Bounded(t), RepOpResponse{From: ceph.PGShard{}, Result: 0, MapEpoch: 12, AckType: cephosd.OSDFlagOnDisk, LastCompleteOnDisk: ceph.EVersion{}})
			return err
		},
		reply: func(in *ClusterMessage) error {
			_, err := in.ReplyUpdateLogMissing(daemontest.Bounded(t), 1, ceph.EVersion{Version: 31, Epoch: 54})
			return err
		},
		check: func(out *ClusterMessage) bool {
			r := out.UpdateLogMissingReply
			return r != nil && r.RepTID == 0x55aa && r.MapEpoch == 54 && r.MinEpoch == 52 && r.PG == cephosd.SPGID{PG: pg, Shard: 0}
		},
	}, {
		name: "query-info",
		request: ClusterOutbound{Query: &cephosd.OSDPGQuery2{PG: cephosd.SPGID{PG: pg, Shard: 2},
			Query: cephosd.PGQuery{Type: cephosd.PGQueryInfo, History: rawStructure(10, 4, 9, 9), EpochSent: 43, To: 2, From: 1}}},
		edit: func(in *ClusterMessage) {
			q := in.Query
			q.Query.Type, q.Query.EpochSent, q.Query.To, q.Query.From, q.PG.PG.Seed = cephosd.PGQueryLog, 1, 5, 6, 77
		},
		// The query type was INFO on receipt: a log reply is refused.
		wrong: func(in *ClusterMessage) error {
			_, err := in.ReplyQueryLog(daemontest.Bounded(t), QueryLogResponse{Epoch: 44, Info: rawStructure(34, 26), Log: rawStructure(7, 3), Missing: rawStructure(5, 2), PastIntervals: rawStructure(1, 1, 0)})
			return err
		},
		reply: func(in *ClusterMessage) error {
			_, err := in.ReplyQueryNotify(daemontest.Bounded(t), QueryNotifyResponse{EpochSent: 44, Info: rawStructure(34, 26, 1), PastIntervals: rawStructure(1, 1, 0), PGFeatures: 1})
			return err
		},
		check: func(out *ClusterMessage) bool {
			n := out.Notify
			return n != nil && n.PG == cephosd.SPGID{PG: pg, Shard: 1} && n.Notify.QueryEpoch == 43 && n.Notify.To == 1 && n.Notify.From == 2
		},
	}, {
		name:    "lease",
		request: testLease(12),
		edit: func(in *ClusterMessage) {
			// Replace the request with another family's.
			in.Lease, in.RepOp = &cephosd.OSDPGLease{PG: cephosd.SPGID{PG: ceph.PGID{Pool: 9}}}, &cephosd.OSDRepOp{TID: 5}
		},
		wrong: func(in *ClusterMessage) error {
			_, err := in.ReplyRepOp(daemontest.Bounded(t), RepOpResponse{From: ceph.PGShard{}, Result: 0, MapEpoch: 12, AckType: cephosd.OSDFlagOnDisk, LastCompleteOnDisk: ceph.EVersion{}})
			return err
		},
		reply: func(in *ClusterMessage) error {
			_, err := in.AckLease(daemontest.Bounded(t), 13, -1, cephosd.PGLeaseAck{})
			return err
		},
		check: func(out *ClusterMessage) bool {
			return out.LeaseAck != nil && out.LeaseAck.PG == testClusterPG
		},
	}, {
		name: "ec-write",
		request: ClusterOutbound{ECWrite: &cephosd.OSDECSubOpWrite{PG: cephosd.SPGID{PG: pg, Shard: 2}, MapEpoch: 55, MinEpoch: 53,
			Op: cephosd.ECSubWrite{Version: 5, From: ceph.PGShard{OSD: 7, Shard: 0}, TID: 0x6611, ReqID: reqID, Rest: []byte("rest")}, Data: []byte("data")}},
		edit: func(in *ClusterMessage) {
			w := in.ECWrite
			w.Op.TID, w.Op.From.Shard, w.MinEpoch, w.PG.PG.Seed = 1, 3, 1, 77
		},
		wrong: func(in *ClusterMessage) error {
			_, err := in.ReplyECRead(daemontest.Bounded(t), ceph.PGShard{}, 55, cephosd.ECSubReadReply{Version: 2}, nil)
			return err
		},
		reply: func(in *ClusterMessage) error {
			_, err := in.ReplyECWrite(daemontest.Bounded(t), ceph.PGShard{OSD: 3, Shard: 2}, 55, cephosd.ECSubWriteReply{Committed: true, Applied: true})
			return err
		},
		check: func(out *ClusterMessage) bool {
			r := out.ECWriteReply
			return r != nil && r.Op.TID == 0x6611 && r.MinEpoch == 53 && r.PG == cephosd.SPGID{PG: pg, Shard: 0}
		},
	}, {
		name: "ec-read",
		request: ClusterOutbound{ECRead: &cephosd.OSDECSubOpRead{PG: cephosd.SPGID{PG: pg, Shard: 2}, MapEpoch: 56, MinEpoch: 53,
			Op: cephosd.ECSubRead{Version: 3, From: ceph.PGShard{OSD: 7, Shard: 0}, TID: 0x6622, Rest: []byte("extents")}, Cost: 4096}},
		edit: func(in *ClusterMessage) {
			r := in.ECRead
			r.Op.TID, r.Op.From.Shard, r.MinEpoch, r.PG.PG.Seed = 1, 3, 1, 77
		},
		wrong: func(in *ClusterMessage) error {
			_, err := in.ReplyECWrite(daemontest.Bounded(t), ceph.PGShard{}, 56, cephosd.ECSubWriteReply{})
			return err
		},
		reply: func(in *ClusterMessage) error {
			_, err := in.ReplyECRead(daemontest.Bounded(t), ceph.PGShard{OSD: 3, Shard: 2}, 56, cephosd.ECSubReadReply{Version: 2, Rest: []byte("lengths")}, []byte("buffers"))
			return err
		},
		check: func(out *ClusterMessage) bool {
			r := out.ECReadReply
			return r != nil && r.Op.TID == 0x6622 && r.MinEpoch == 53 && r.PG == cephosd.SPGID{PG: pg, Shard: 0}
		},
	}} {
		if _, err := client.Send(daemontest.Bounded(t), 1, c.request); err != nil {
			t.Fatal(c.name, err)
		}
		in := nextCluster(t, server)
		c.edit(in)
		in.Generation, in.Transaction = 2, 1234
		if err := c.wrong(in); !errors.Is(err, ErrClusterNotRequest) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal(c.name, "answered by another family's helper", err)
		}
		copied := *in
		if err := c.reply(&copied); err != nil {
			t.Fatal(c.name, err)
		}
		if err := c.reply(in); !errors.Is(err, ErrClusterReplyDuplicate) {
			t.Fatal(c.name, "answered twice", err)
		}
		if out := nextCluster(t, client); !c.check(out) || out.Generation != 1 {
			t.Fatalf("%s reply %+v", c.name, out)
		}
	}
}

// A request's reply handle stays in the generation the request arrived in:
// after the peer restarts, setting the old message's Generation to 2
// does not let its reply reach the new instance.
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterReplyStaysInItsGeneration(t *testing.T) {
	p, replacement := newClusterRestartPair(t)
	client, server := p.connect(t)
	if _, err := client.Send(daemontest.Bounded(t), 1, testLease(1)); err != nil {
		t.Fatal(err)
	}
	old := nextCluster(t, server)
	_ = p.clientCluster.Close()
	carried, err := server.Send(daemontest.Bounded(t), 1, testLease(5))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replacement.Dial(daemontest.Bounded(t), p.serverAddress); err != nil {
		t.Fatal(err)
	}
	select {
	case <-carried.Done():
	case <-daemontest.Bounded(t).Done():
		t.Fatal("the carried send has no outcome")
	}
	if id := server.Identity(); id.Generation != 2 || !id.PeerRestarted {
		t.Fatalf("identity after the restart %+v", id)
	}
	old.Generation = 2
	if _, err := old.AckLease(daemontest.Bounded(t), 2, -1, cephosd.PGLeaseAck{}); !errors.Is(err, messenger.ErrStaleGeneration) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("an old request answered in a later generation", err)
	}
	if _, err := server.Send(daemontest.Bounded(t), 2, testLease(6)); err != nil {
		t.Fatal("generation 2 is current", err)
	}
}

// awaitClusterState blocks under bounded(t) until c's state satisfies
// cond.
func awaitClusterState(t *testing.T, c *Cluster, cond func(ClusterState) bool) ClusterState {
	t.Helper()
	ctx := daemontest.Bounded(t)
	for {
		c.mu.Lock()
		changed := c.changed
		c.mu.Unlock()
		if s := c.State(); cond(s) {
			return s
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("cluster state %+v", c.State())
		}
	}
}

// listeningCluster starts osd.id with a cluster listener and options.
func listeningCluster(t *testing.T, id string, nonce uint32, options ClusterOptions) (*Cluster, []ceph.Address) {
	t.Helper()
	d := dialTestOSDDaemon(t, newFakeOSDMon(t, id, id), id)
	if _, err := d.WaitRotatingKeys(daemontest.Bounded(t), 0); err != nil {
		t.Fatal(err)
	}
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addresses := []ceph.Address{{Type: 2, Nonce: nonce, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}
	options.Listener, options.Addresses = bound, addresses
	if options.Authorize == nil {
		options.Authorize = func(context.Context, ClusterIdentity) error { return nil }
	}
	c, err := d.Cluster(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, addresses
}

// dialingCluster starts osd.id at addresses without a listener.
func dialingCluster(t *testing.T, id string, addresses []ceph.Address, options ClusterOptions) *Cluster {
	t.Helper()
	d := dialTestOSDDaemon(t, newFakeOSDMon(t, id, id), id)
	options.Addresses = addresses
	if options.Authorize == nil {
		options.Authorize = func(context.Context, ClusterIdentity) error { return nil }
	}
	c, err := d.Cluster(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// An accepted CLIENT_IDENT of a peer that was live when Authorize ran
// takes no reservation. If that peer's link ends and another peer takes
// the freed slot before the handshake finishes, the new link is refused
// instead of exceeding MaxPeers (or MaxPendingPeers).
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterUnreservedContinuationRechecksCapacity(t *testing.T) {
	for name, limits := range map[string]struct{ peers, pending int }{"peers": {1, 1}, "pending": {2, 1}} {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			armed, entered, release := false, make(chan struct{}), make(chan struct{})
			server, serverAddress := listeningCluster(t, "3", 33, ClusterOptions{MaxPeers: limits.peers, MaxPendingPeers: limits.pending,
				Authorize: func(_ context.Context, id ClusterIdentity) error {
					mu.Lock()
					pause := armed && id.Entity == "osd.7"
					armed = armed && !pause
					mu.Unlock()
					if pause {
						close(entered)
						<-release
					}
					return nil
				}})
			addressA := []ceph.Address{daemontest.UnusedAddress(t, 77)}
			a := dialingCluster(t, "7", addressA, ClusterOptions{})
			if _, err := a.Dial(daemontest.Bounded(t), serverAddress); err != nil {
				t.Fatal(err)
			}
			peerA, err := server.Accept(daemontest.Bounded(t))
			if err != nil {
				t.Fatal(err)
			}
			// A new instance of osd.7 at the same address identifies while
			// osd.3 still holds the old instance's session (Live): its
			// Authorize pauses.
			_ = a.Close()
			mu.Lock()
			armed = true
			mu.Unlock()
			restarted := dialingCluster(t, "7", addressA, ClusterOptions{})
			dialed := make(chan error, 1)
			go func() {
				_, err := restarted.Dial(daemontest.Bounded(t), serverAddress)
				dialed <- err
			}()
			select {
			case <-entered:
			case <-daemontest.Bounded(t).Done():
				t.Fatal("the continuation did not reach Authorize")
			}
			// The old session ends and osd.9 takes the freed slot, pending.
			_ = peerA.Close()
			awaitClusterState(t, server, func(s ClusterState) bool { return s.Peers == 0 })
			b := dialingCluster(t, "9", []ceph.Address{daemontest.UnusedAddress(t, 99)}, ClusterOptions{})
			if _, err := b.Dial(daemontest.Bounded(t), serverAddress); err != nil {
				t.Fatal(err)
			}
			awaitClusterState(t, server, func(s ClusterState) bool { return s.Peers == 1 && s.Pending == 1 })
			close(release)
			s := awaitClusterState(t, server, func(s ClusterState) bool { return s.Handshakes == 0 })
			if s.Peers > limits.peers || s.Pending > limits.pending || s.Accepted != 2 {
				t.Fatalf("capacity exceeded %+v", s)
			}
			if n := len(s.Recent); n == 0 || !errors.Is(s.Recent[n-1].Err, ErrClusterPeerLimit) || !s.Recent[n-1].Refused ||
				s.Recent[n-1].Stage != "admission" || s.Recent[n-1].Entity != "osd.7" {
				t.Fatalf("refusal %+v", s.Recent)
			}
			select {
			case err := <-dialed:
				if err != nil {
					t.Logf("worker exited with %v", err)
				}
			case <-daemontest.Bounded(t).Done():
				t.Fatal("the restarted instance's Dial did not return")
			}
		})
	}
}

// Dial's Live check is a snapshot too: a link to the target that is live
// in the session layer but not a peer (here established directly, as one
// that appeared after the snapshot) is a new peer, refused when another
// peer holds the only slot.
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterDialRechecksCapacity(t *testing.T) {
	_, serverAddress := listeningCluster(t, "3", 33, ClusterOptions{})
	_, otherAddress := listeningCluster(t, "9", 99, ClusterOptions{})
	c := dialingCluster(t, "7", []ceph.Address{daemontest.UnusedAddress(t, 77)}, ClusterOptions{MaxPeers: 1})
	l, err := c.lossless.Dial(daemontest.Bounded(t), serverAddress, func(context.Context, messenger.LinkIdentity) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Dial(daemontest.Bounded(t), otherAddress); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Dial(daemontest.Bounded(t), serverAddress); !errors.Is(err, ErrClusterPeerLimit) {
		t.Fatal("a new peer beyond MaxPeers", err)
	}
	select {
	case <-l.Done():
	case <-daemontest.Bounded(t).Done():
		t.Fatal("the refused link stayed open")
	}
	if s := c.State(); s.Peers != 1 {
		t.Fatalf("cluster state %+v", s)
	}
}

// Concurrent Dial calls for one peer converge on its one lossless link.
// Callers that found the link live take no reservation of their own, so
// whichever of them publishes the link must count the first caller's
// reservation as this peer's slot, not another peer's: with MaxPeers=1
// every caller gets the one peer and its link stays open.
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterConcurrentDialsShareOneSlot(t *testing.T) {
	const callers = 16
	for round := 0; round < 10; round++ {
		_, serverAddress := listeningCluster(t, "5", 55, ClusterOptions{})
		var once sync.Once
		entered, release := make(chan struct{}), make(chan struct{})
		c := dialingCluster(t, "3", []ceph.Address{daemontest.UnusedAddress(t, 33)}, ClusterOptions{MaxPeers: 1,
			Authorize: func(context.Context, ClusterIdentity) error {
				first := false
				once.Do(func() { first = true })
				if first {
					close(entered)
					<-release
				}
				return nil
			}})
		type result struct {
			peer *ClusterPeer
			err  error
		}
		results := make(chan result, callers+1)
		dial := func(ctx context.Context) {
			p, err := c.Dial(ctx, serverAddress)
			results <- result{p, err}
		}
		ctx := daemontest.Bounded(t)
		go dial(ctx)
		select {
		case <-entered:
		case <-daemontest.Bounded(t).Done():
			t.Fatal("the first Dial did not reach Authorize")
		}
		if !c.lossless.Live(serverAddress) {
			t.Fatal("the link being established is not live")
		}
		ready := make(chan struct{}, callers)
		for range callers {
			go dial(clienttest.ObserveWait(ctx, ready))
		}
		daemontest.ReleaseAfterWaiters(t, ctx, ready, release)
		var first *ClusterPeer
		for range callers + 1 {
			var r result
			select {
			case r = <-results:
			case <-daemontest.Bounded(t).Done():
				t.Fatalf("round %d: a Dial did not return", round)
			}
			if r.err != nil {
				t.Fatalf("round %d: %v", round, r.err)
			}
			if first == nil {
				first = r.peer
			} else if r.peer != first {
				t.Fatalf("round %d: two peers for one address", round)
			}
		}
		select {
		case <-first.link.Done():
			t.Fatalf("round %d: the shared link was closed", round)
		default:
		}
		if s := c.State(); s.Peers != 1 {
			t.Fatalf("round %d: state %+v", round, s)
		}
		_ = c.Close()
	}
}

// A frame of exactly MaxFrameSize, header included, is delivered under the
// default MaxBufferedBytes (MaxFrameSize): the inbound queue counts each
// message's segments plus 64 bytes, and refuses a message only behind
// undelivered ones.
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterDefaultBufferDeliversMaximumFrame(t *testing.T) {
	const limit = 4096
	server, serverAddress := listeningCluster(t, "3", 33, ClusterOptions{MaxFrameSize: limit})
	client := dialingCluster(t, "7", []ceph.Address{daemontest.UnusedAddress(t, 77)}, ClusterOptions{MaxFrameSize: limit})
	out, err := client.Dial(daemontest.Bounded(t), serverAddress)
	if err != nil {
		t.Fatal(err)
	}
	in, err := server.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	front := bytes.Repeat([]byte{7}, limit-message.HeaderSize)
	if _, err := out.Send(daemontest.Bounded(t), 1, ClusterOutbound{Raw: &presence.OutboundMessage{Type: 0x99, Version: 1, CompatVersion: 1, Front: front}}); err != nil {
		t.Fatal(err)
	}
	m := nextCluster(t, in)
	if m.Type != 0x99 || !bytes.Equal(m.Front, front) {
		t.Fatalf("delivered type %#x, %d front bytes", m.Type, len(m.Front))
	}
}

func TestOSDClusterInboundOverflowEndsPeer(t *testing.T) {
	ctx := daemontest.Bounded(t)
	server, addr := listeningCluster(t, "3", 33, ClusterOptions{MaxBufferedMessages: 1})
	client := dialingCluster(t, "7", []ceph.Address{daemontest.UnusedAddress(t, 77)}, ClusterOptions{})
	out, err := client.Dial(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	in, err := server.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := byte(1); i <= 2; i++ {
		raw := presence.OutboundMessage{Type: daemonInboundRawType, Version: 1, CompatVersion: 1, Front: []byte{i}}
		if _, err := out.Send(ctx, 1, ClusterOutbound{Raw: &raw}); err != nil {
			t.Fatal(i, err)
		}
	}
	select {
	case <-in.Done():
		if !errors.Is(in.Err(), messenger.ErrLimitExceeded) {
			t.Fatal("overflow", in.Err())
		}
	case <-ctx.Done():
		t.Fatal("queue overflow left cluster peer alive", ctx.Err())
	}
}

// Dial calls for a peer whose incoming session is being accepted converge
// on the link that handshake installs, and may adopt it before the
// handshake publishes it. The handshake then reuses that peer: every Dial
// handle stays open, Accept returns the same peer, and nothing is refused.
//
//spec:unit OSD daemon peering and replication messages
func TestOSDClusterAcceptReusesLinkAdoptedByDial(t *testing.T) {
	const callers = 32
	for round := 0; round < 10; round++ {
		d := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
		if _, err := d.WaitRotatingKeys(daemontest.Bounded(t), 0); err != nil {
			t.Fatal(err)
		}
		bound, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listener := &daemontest.PausingListener{Listener: bound, Entered: make(chan struct{}), Resume: make(chan struct{})}
		serverAddress := []ceph.Address{{Type: 2, Nonce: 33, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}
		server, err := d.Cluster(ClusterOptions{Listener: listener, Addresses: serverAddress, MaxPeers: 1,
			Authorize: func(context.Context, ClusterIdentity) error { return nil }})
		if err != nil {
			t.Fatal(err)
		}
		clientAddress := []ceph.Address{daemontest.UnusedAddress(t, 77)}
		client := dialingCluster(t, "7", clientAddress, ClusterOptions{})
		dialed := make(chan error, 1)
		go func() {
			_, err := client.Dial(daemontest.Bounded(t), serverAddress)
			dialed <- err
		}()
		select {
		case <-listener.Entered:
		case <-daemontest.Bounded(t).Done():
			t.Fatal("the incoming handshake did not complete")
		}
		type result struct {
			peer *ClusterPeer
			err  error
		}
		results := make(chan result, callers)
		ctx := daemontest.Bounded(t)
		ready := make(chan struct{}, callers)
		for range callers {
			go func() {
				p, err := server.Dial(clienttest.ObserveWait(ctx, ready), clientAddress)
				results <- result{p, err}
			}()
		}
		daemontest.ReleaseAfterWaiters(t, ctx, ready, listener.Resume)
		var first *ClusterPeer
		for range callers {
			var r result
			select {
			case r = <-results:
			case <-daemontest.Bounded(t).Done():
				t.Fatalf("round %d: a Dial did not return", round)
			}
			if r.err != nil {
				t.Fatalf("round %d: Dial: %v", round, r.err)
			}
			if first == nil {
				first = r.peer
			} else if r.peer != first {
				t.Fatalf("round %d: two peers for one link", round)
			}
		}
		accepted, err := server.Accept(daemontest.Bounded(t))
		if err != nil {
			t.Fatalf("round %d: Accept: %v", round, err)
		}
		if accepted != first {
			t.Fatalf("round %d: Accept returned another peer", round)
		}
		select {
		case err := <-dialed:
			if err != nil {
				t.Fatalf("round %d: the incoming Dial: %v", round, err)
			}
		case <-daemontest.Bounded(t).Done():
			t.Fatalf("round %d: the incoming Dial did not return", round)
		}
		select {
		case <-first.Done():
			t.Fatalf("round %d: the shared link was closed: %v", round, first.Err())
		default:
		}
		if s := server.State(); s.Peers != 1 || s.Accepted != 1 || s.Refused+s.Failed != 0 {
			t.Fatalf("round %d: server state %+v", round, s)
		}
		_ = server.Close()
		_ = client.Close()
	}
}

func TestOSDDialReservesOnlyOpenCapacity(t *testing.T) {
	ctx := daemontest.Bounded(t)
	n, addresses := listeningCluster(t, "3", 33, ClusterOptions{MaxPeers: 2, MaxPendingPeers: 1})
	b := dialingCluster(t, "7", []ceph.Address{daemontest.UnusedAddress(t, 77)}, ClusterOptions{})
	silent, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(silent)
	target := []ceph.Address{{Type: 2, Nonce: 99, Endpoint: silent.Addr().(*net.TCPAddr).AddrPort()}}
	dial, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); _, _ = n.Dial(dial, target) }()
	deadline, _ := ctx.Deadline()
	if err := silent.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	conn, err := silent.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(conn)
	if _, err := b.Dial(ctx, addresses); err != nil {
		t.Fatal("incoming peer", err, n.State())
	}
	if _, err := n.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Dial(ctx, addresses); !errors.Is(err, ErrClusterPeerLimit) {
		t.Fatal("third peer", err)
	}
	cancel()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

//spec:unit OSD daemon peering and replication messages
func TestOSDClusterCanceledDialTakeover(t *testing.T) {
	ctx := daemontest.Bounded(t)
	silent, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(silent)
	target := []ceph.Address{{Type: 2, Nonce: 1, Endpoint: silent.Addr().(*net.TCPAddr).AddrPort()}}
	bound, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gate := &daemontest.PausingListener{Listener: bound, Entered: make(chan struct{}), Resume: make(chan struct{})}
	addresses := []ceph.Address{{Type: 2, Nonce: 2, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}
	d := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
	if _, err := d.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal(err)
	}
	a, err := d.Cluster(ClusterOptions{Listener: gate, Addresses: addresses, MaxPeers: 1, Authorize: func(context.Context, ClusterIdentity) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	resume := sync.OnceFunc(func() { close(gate.Resume) })
	defer resume()
	b := dialingCluster(t, "7", target, ClusterOptions{})
	dial, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := a.Dial(dial, target); result <- err }()
	deadline, _ := ctx.Deadline()
	if err := silent.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	conn, err := silent.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(conn)
	if _, err := b.Dial(ctx, addresses); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gate.Entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	resume()
	for {
		a.mu.Lock()
		done, changed := a.admission.Handshakes == 0, a.changed
		a.mu.Unlock()
		if done {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if s := a.State(); s.Peers != 1 || s.Continued != 1 || s.Pending != 0 || s.Accepted != 0 {
		t.Fatalf("takeover: %+v", s)
	}
	if _, err := a.Dial(ctx, addresses); !errors.Is(err, ErrClusterPeerLimit) {
		t.Fatal("second peer", err)
	}
	p, err := a.Dial(ctx, target)
	if err != nil || p.Err() != nil {
		t.Fatal("retained peer", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
