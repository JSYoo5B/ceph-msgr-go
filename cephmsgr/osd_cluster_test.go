package cephmsgr

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"sync"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

// OSD cluster sessions between two Go OSDs: osd.3 accepts on its cluster
// listener and osd.7 dials it. Each daemon's OSD service ticket is sealed
// with rotating secret 5, which the other holds.

type clusterPair struct {
	server, client *OSDDaemon
	serverCluster  *OSDCluster
	clientCluster  *OSDCluster
	serverAddress  []OSDAddress
	clientAddress  []OSDAddress

	mu       sync.Mutex
	admitted []OSDClusterIdentity
}

func (p *clusterPair) authorize(_ context.Context, id OSDClusterIdentity) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.admitted = append(p.admitted, id.clone())
	return nil
}

func (p *clusterPair) seen() []OSDClusterIdentity {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.admitted)
}

// unusedAddress is a msgr2 address nothing listens on.
func unusedAddress(t *testing.T, nonce uint32) OSDAddress {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := OSDAddress{Type: 2, Nonce: nonce, Endpoint: l.Addr().(*net.TCPAddr).AddrPort()}
	l.Close()
	return a
}

func newClusterPair(t *testing.T) *clusterPair {
	t.Helper()
	p := &clusterPair{server: dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")}
	if _, err := p.server.WaitRotatingKeys(bounded(t), 0); err != nil {
		t.Fatal(err)
	}
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p.serverAddress = []OSDAddress{{Type: 2, Nonce: 33, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}
	p.serverCluster, err = p.server.Cluster(OSDClusterOptions{Listener: bound, Addresses: p.serverAddress, Authorize: p.authorize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.serverCluster.Close() })
	p.clientAddress = []OSDAddress{unusedAddress(t, 77)}
	p.startClient(t)
	return p
}

// startClient starts a new instance of osd.7 at the same cluster address:
// a new daemon and cluster, so a new client cookie.
func (p *clusterPair) startClient(t *testing.T) {
	t.Helper()
	p.client = dialTestOSDDaemon(t, newFakeOSDMon(t, "7", "7"), "7")
	c, err := p.client.Cluster(OSDClusterOptions{Addresses: p.clientAddress, Authorize: p.authorize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	p.clientCluster = c
}

// connect dials osd.3 from osd.7 and returns both ends.
func (p *clusterPair) connect(t *testing.T) (client, server *OSDClusterPeer) {
	t.Helper()
	client, err := p.clientCluster.Dial(bounded(t), p.serverAddress)
	if err != nil {
		t.Fatal(err)
	}
	server, err = p.serverCluster.Accept(bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

var testClusterPG = SPGID{PG: PGID{Pool: 2, Seed: 5}, Shard: -1}

func testLease(epoch uint32) OSDClusterOutbound {
	return OSDClusterOutbound{Lease: &OSDPGLease{Epoch: epoch, PG: testClusterPG,
		Lease: PGLease{ReadableUntil: PGSpan{Seconds: 9}, ReadableUntilUB: PGSpan{Seconds: 10}, Interval: PGSpan{Seconds: 8}}}}
}

func nextCluster(t *testing.T, p *OSDClusterPeer) *OSDClusterMessage {
	t.Helper()
	m, err := p.Next(bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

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
		if id.Generation != 0 || id.Features&session.OSDClusterFeatures != session.OSDClusterFeatures && id.Features != 0 {
			t.Fatal("authorized identity", id)
		}
	}
	dialed, accepted := client.Identity(), server.Identity()
	if !dialed.Dialed || dialed.PeerID != 3 || dialed.IdentityBound || dialed.Entity != "" || dialed.Generation != 1 ||
		dialed.Features != session.OSDClusterFeatures || !slices.Equal(dialed.Addresses, p.serverAddress) {
		t.Fatalf("dialed identity %+v", dialed)
	}
	if accepted.Dialed || accepted.PeerID != 7 || !accepted.IdentityBound || accepted.Entity != "osd.7" || accepted.SecretID != 5 ||
		accepted.Generation != 1 || accepted.PeerRestarted || accepted.Features != session.OSDClusterFeatures ||
		!slices.Equal(accepted.Addresses, p.clientAddress) {
		t.Fatalf("accepted identity %+v", accepted)
	}
	// The negotiated mask carries OSD_REPOP_MLCOD (16), which a stock
	// primary asserts before it builds an MOSDRepOp.
	if accepted.Features&(1<<16) == 0 || accepted.Features&(1<<46) == 0 || accepted.Features&(1<<50) == 0 {
		t.Fatalf("cluster features %#x", accepted.Features)
	}
	// Dial returns the existing peer.
	again, err := p.clientCluster.Dial(bounded(t), p.serverAddress)
	if err != nil || again != client {
		t.Fatal("second Dial", again, err)
	}

	// A lease delivered decoded, answered once in its generation.
	s, err := client.Send(bounded(t), 1, testLease(12))
	if err != nil {
		t.Fatal(err)
	}
	in := nextCluster(t, server)
	if in.Lease == nil || in.Type != OSDPGLeaseMessage || in.Generation != 1 || in.Lease.Epoch != 12 || in.Lease.PG != testClusterPG {
		t.Fatalf("lease %+v", in)
	}
	if err := s.Result(bounded(t)); err != nil {
		t.Fatal("lease send", err)
	}
	if got, _ := s.WrittenIn(); !slices.Equal(got, []uint64{1}) || s.AcknowledgedIn() != 1 || s.Generation() != 1 {
		t.Fatal("lease outcome", got, s.AcknowledgedIn())
	}
	if _, err := in.ReplyRepOp(bounded(t), PGShard{OSD: 3, Shard: -1}, 0, 12, OSDFlagOnDisk, EVersion{}); !errors.Is(err, ErrOSDClusterNotRequest) || !errors.Is(err, ErrNotSent) {
		t.Fatal("a lease answered as a repop", err)
	}
	ack, err := in.AckLease(bounded(t), 13, -1, PGLeaseAck{ReadableUntilUB: PGSpan{Seconds: 10}})
	if err != nil {
		t.Fatal(err)
	}
	copied := *in
	if _, err := copied.AckLease(bounded(t), 13, -1, PGLeaseAck{}); !errors.Is(err, ErrOSDClusterReplyDuplicate) {
		t.Fatal("second lease ack", err)
	}
	out := nextCluster(t, client)
	if out.LeaseAck == nil || out.LeaseAck.Epoch != 13 || out.LeaseAck.PG != testClusterPG || out.LeaseAck.LeaseAck.ReadableUntilUB.Seconds != 10 {
		t.Fatalf("lease ack %+v", out)
	}
	if err := ack.Result(bounded(t)); err != nil {
		t.Fatal(err)
	}

	// A replication op is answered with the correlation of the request.
	op := OSDRepOp{TID: 41, MapEpoch: 12, MinEpoch: 11, ReqID: OSDRequestID{NameType: 8, NameNum: 4100, TID: 3}, PG: SPGID{PG: testClusterPG.PG, Shard: -1},
		Object: HObject{Name: "obj", Hash: 5, Pool: 2}, AcksWanted: OSDFlagOnDisk, Version: EVersion{Version: 1, Epoch: 12},
		PGStats: []byte{30, 22, 0, 0, 0, 0}, NewTempObject: []byte{4, 3, 0, 0, 0, 0}, DiscardTempObject: []byte{4, 3, 0, 0, 0, 0},
		From: PGShard{OSD: 7, Shard: -1}, Data: []byte("transaction")}
	if _, err := client.Send(bounded(t), 1, OSDClusterOutbound{RepOp: &op}); err != nil {
		t.Fatal(err)
	}
	in = nextCluster(t, server)
	if in.RepOp == nil || in.Transaction != 41 || in.RepOp.TID != 41 || string(in.RepOp.Data) != "transaction" {
		t.Fatalf("repop %+v", in)
	}
	if _, err := in.ReplyRepOp(bounded(t), PGShard{OSD: 3, Shard: -1}, 0, 12, OSDFlagOnDisk, EVersion{Version: 1, Epoch: 12}); err != nil {
		t.Fatal(err)
	}
	out = nextCluster(t, client)
	if r := out.RepOpReply; r == nil || out.Transaction != 41 || r.ReqID != op.ReqID || r.PG != op.PG || r.AckType != OSDFlagOnDisk || r.From.OSD != 3 || r.MinEpoch != 11 {
		t.Fatalf("repop reply %+v", out)
	}

	// Exactly one field.
	if _, err := client.Send(bounded(t), 1, OSDClusterOutbound{}); !errors.Is(err, ErrOSDPeerContent) || !errors.Is(err, ErrNotSent) {
		t.Fatal("empty outbound", err)
	}
	two := testLease(1)
	two.Raw = &MonOutboundMessage{Type: 0x99}
	if _, err := client.Send(bounded(t), 1, two); !errors.Is(err, ErrOSDPeerContent) {
		t.Fatal("two fields", err)
	}
	// A stale generation is refused before any write.
	if _, err := client.Send(bounded(t), 2, testLease(1)); !errors.Is(err, ErrStaleGeneration) || !errors.Is(err, ErrNotSent) {
		t.Fatal("stale generation", err)
	}
	// Other types are delivered raw.
	if _, err := client.Send(bounded(t), 1, OSDClusterOutbound{Raw: &MonOutboundMessage{Type: 0x99, Version: 1, CompatVersion: 1, Front: []byte{1, 2}}}); err != nil {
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
func TestOSDClusterSessionResumesWithoutDuplicates(t *testing.T) {
	p := newClusterPair(t)
	client, server := p.connect(t)
	for i := range uint32(3) {
		if _, err := client.Send(bounded(t), 1, testLease(i+1)); err != nil {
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
	last, err := client.Send(bounded(t), 1, testLease(4))
	if err != nil {
		t.Fatal(err)
	}
	if in := nextCluster(t, server); in.Lease == nil || in.Lease.Epoch != 4 {
		t.Fatalf("after the resumption %+v", in)
	}
	if err := last.Result(bounded(t)); err != nil {
		t.Fatal(err)
	}
	if s := client.State(); s.Generation != 1 || s.Closed {
		t.Fatalf("client after the break %+v", s)
	}
	if s := server.State(); s.Generation != 1 || s.Resets != 0 {
		t.Fatalf("server after the break %+v", s)
	}
}

// A restarted peer (a new instance at the same address, new client cookie)
// continues the session as lossless_peer does: the accepted generation
// increases with PeerRestarted and nothing is published. What happens to a
// message queued for the old instance depends, as natively, on the new
// instance's global sequence (internal/session covers each branch with a
// fixed one): above the session's, it is carried under the same handle and
// acknowledged in generation 2; below it, the reconnecting session is
// dropped and the message finishes as not sent (or uncertain when it was
// written to the old instance's closing transport).
func TestOSDClusterPeerRestartBeginsANewGeneration(t *testing.T) {
	p := newClusterPair(t)
	client, server := p.connect(t)
	if _, err := client.Send(bounded(t), 1, testLease(1)); err != nil {
		t.Fatal(err)
	}
	nextCluster(t, server)
	p.clientCluster.Close()
	if _, err := client.Send(bounded(t), 1, testLease(2)); !errors.Is(err, ErrNotSent) {
		t.Fatal("send on a closed cluster", err)
	}
	// osd.3 queues for osd.7 while it is down; its reconnects fail.
	carried, err := server.Send(bounded(t), 1, testLease(5))
	if err != nil {
		t.Fatal(err)
	}

	p.startClient(t)
	restarted, err := p.clientCluster.Dial(bounded(t), p.serverAddress)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-carried.Done():
	case <-bounded(t).Done():
		t.Fatal("the carried send has no outcome")
	}
	id := server.Identity()
	if id.Generation != 2 || !id.PeerRestarted || id.Entity != "osd.7" {
		t.Fatalf("identity after the restart %+v", id)
	}
	written, _ := carried.WrittenIn()
	switch state, cause := carried.State(); state {
	case OSDClusterSendAcknowledged:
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
	case OSDClusterSendNotSent, OSDClusterSendUncertain:
		if !errors.Is(cause, session.ErrPeerReset) || carried.AcknowledgedIn() != 0 || (state == OSDClusterSendNotSent) != (len(written) == 0) {
			t.Fatal("dropped outcome", state, cause, written)
		}
		if s := server.State(); s.Resets != 1 {
			t.Fatalf("dropped without a reset %+v", s)
		}
	default:
		t.Fatal("outcome", state, cause)
	}
	if _, err := server.Send(bounded(t), 1, testLease(6)); !errors.Is(err, ErrStaleGeneration) {
		t.Fatal("send for the replaced generation", err)
	}
	if _, err := server.Send(bounded(t), 2, testLease(7)); err != nil {
		t.Fatal(err)
	}
	for {
		in := nextCluster(t, restarted)
		if in.Lease != nil && in.Lease.Epoch == 7 {
			break
		}
	}
	if st := p.serverCluster.State(); st.Accepted != 1 || st.Continued != 1 || st.Peers != 1 {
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
// ErrMalformedMessage. The sender's handle is uncertain.
func TestOSDClusterRefusesMalformedPeeringMessages(t *testing.T) {
	p := newClusterPair(t)
	client, server := p.connect(t)
	if _, err := client.Send(bounded(t), 1, testLease(1)); err != nil {
		t.Fatal(err)
	}
	bad, err := client.Send(bounded(t), 1, OSDClusterOutbound{Raw: &MonOutboundMessage{Type: OSDPGLeaseMessage, Version: 2, CompatVersion: 1, Front: []byte{1}}})
	if err != nil {
		t.Fatal(err)
	}
	if in := nextCluster(t, server); in.Lease == nil {
		t.Fatalf("first message %+v", in)
	}
	_, err = server.Next(bounded(t))
	if !errors.Is(err, ErrOSDPeerExpired) || !errors.Is(err, ErrMalformedMessage) || !errors.Is(err, ErrOSDPeerVersion) {
		t.Fatal("refused message", err)
	}
	var unknown *OutcomeUnknownError
	if err := bad.Result(bounded(t)); !errors.As(err, &unknown) {
		t.Fatal("refused message outcome", err)
	}
}

func TestOSDClusterValidatesItsOptions(t *testing.T) {
	o := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
	v2 := []OSDAddress{{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:6800")}}
	v1 := []OSDAddress{{Type: 1, Endpoint: netip.MustParseAddrPort("127.0.0.1:6801")}}
	for name, options := range map[string]OSDClusterOptions{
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
