package mds

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	mdsclient "github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The MDS messenger between Go daemons (mds.a accepts, mds.b dials) and
// with the repository's Go CephFS client. Both ends share the Go frame
// codec and CephX implementation, so these tests check identity, routing,
// generations and refusals, not wire compatibility with a stock MDS or
// client. Every service ticket is sealed with rotating secret 5, which
// every daemon holds.

// mdsServiceTickets issues the extra tickets of one principal: a ticket per
// service whose blob is real ticket info for the entity, sealed with
// rotating secret 5.
func mdsServiceTickets(services []uint32, entityType uint32, entityID string, gid uint64) func(cephx.Key, []byte, time.Duration) ([]byte, error) {
	return func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error) {
		if ttl == 0 {
			ttl = time.Hour
		}
		out := wire.Encoder{}
		out.U8(1)
		out.U32(uint32(len(services)))
		for _, service := range services {
			e := wire.Encoder{}
			e.U8(1)
			e.Raw(encoded)
			e.U32(uint32(ttl / time.Second))
			e.U32(uint32(ttl % time.Second))
			encrypted, err := key.Seal(4, e.Data)
			if err != nil {
				return nil, err
			}
			blob := wire.Encoder{}
			blob.U8(1)
			blob.U64(5)
			ticket, err := daemontest.PeerTicketInfo(key, encoded, entityType, entityID, gid)
			if err != nil {
				return nil, err
			}
			blob.Bytes(ticket)
			out.U32(service)
			out.U8(1)
			out.Bytes(encrypted)
			out.U8(0)
			out.Bytes(blob.Data)
		}
		return out.Data, nil
	}
}

// mdsNode is one Go MDS serving its messenger; its hooks record what they
// admitted.
type mdsNode struct {
	daemon    *Daemon
	messenger *Messenger
	addresses []ceph.Address

	mu       sync.Mutex
	peers    []PeerIdentity
	clients  []ClientIdentity
	commands []presence.PeerIdentity
}

func (n *mdsNode) authorizePeer(_ context.Context, id PeerIdentity) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	id.Addresses = slices.Clone(id.Addresses)
	n.peers = append(n.peers, id)
	return nil
}

func (n *mdsNode) authorizeClient(_ context.Context, id ClientIdentity) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.clients = append(n.clients, id.clone())
	return nil
}

func (n *mdsNode) authorizeCommand(_ context.Context, id presence.PeerIdentity) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.commands = append(n.commands, id)
	return nil
}

func (n *mdsNode) seenPeers() []PeerIdentity {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.peers)
}

func (n *mdsNode) seenClients() []ClientIdentity {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.clients)
}

// listenMDS binds a loopback listener and returns it with the msgr2 address
// vector naming it.
func listenMDS(t *testing.T, nonce uint32) (net.Listener, []ceph.Address) {
	t.Helper()
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return bound, []ceph.Address{{Type: 2, Nonce: nonce, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}
}

// startMDSNode starts mds.<name> (global ID gid) advertising addresses and
// serving its messenger on bound.
func startMDSNode(t *testing.T, name string, gid uint64, addresses []ceph.Address, bound net.Listener, edit func(*MessengerOptions)) *mdsNode {
	t.Helper()
	f := newFakeMDSMon(t)
	f.Name, f.Gids = name, []uint64{gid}
	f.ExtraTickets = mdsServiceTickets([]uint32{ceph.EntityTypeMgr, ceph.EntityTypeOSD, ceph.EntityTypeMDS, ceph.EntityTypeMon}, ceph.EntityTypeMDS, name, gid)
	d := dialTestMDS(t, f, func(o *Options) {
		o.Identity, o.Addresses = "mds."+name, addresses
		o.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint == daemontest.FakeMonEndpoint {
				client, peer := net.Pipe()
				f.Serve(peer)
				return client, nil
			}
			var dialer net.Dialer
			return dialer.DialContext(ctx, network, endpoint)
		}
	})
	f.Next(t)
	if _, err := d.WaitRotatingKeys(daemontest.Bounded(t), 0); err != nil {
		t.Fatal(err)
	}
	n := &mdsNode{daemon: d, addresses: addresses}
	options := MessengerOptions{Listener: bound, AuthorizePeer: n.authorizePeer, AuthorizeClient: n.authorizeClient,
		AuthorizeCommand: n.authorizeCommand, ClientContentFeatures: true, MaxFrameSize: 64 << 10}
	if edit != nil {
		edit(&options)
	}
	m, err := d.Serve(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	n.messenger = m
	return n
}

// mdsPair is mds.a, which accepts at aAddresses, and mds.b (rank 1), which
// dials it. mds.b advertises an address nothing listens on, so mds.a's
// reconnects to it fail, and serves on another socket.
type mdsPair struct {
	a, b       *mdsNode
	aAddresses []ceph.Address
	bAddresses []ceph.Address
	edit       func(*MessengerOptions)
}

func newMDSPair(t *testing.T, edit func(*MessengerOptions)) *mdsPair {
	t.Helper()
	bound, addresses := listenMDS(t, 31)
	p := &mdsPair{aAddresses: addresses, edit: edit}
	p.a = startMDSNode(t, "a", 50, addresses, bound, edit)
	unused := daemontest.UnusedAddress(t, 77)
	p.bAddresses = []ceph.Address{{Type: 2, Nonce: unused.Nonce, Endpoint: unused.Endpoint}}
	p.startB(t)
	return p
}

// startB starts a new instance of mds.b at the same address vector: a new
// daemon and messenger, so a new client cookie.
func (p *mdsPair) startB(t *testing.T) {
	t.Helper()
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p.b = startMDSNode(t, "b", 51, p.bAddresses, bound, p.edit)
	if err := p.b.daemon.SetMessengerName(1); err != nil {
		t.Fatal(err)
	}
}

// connect dials mds.a from mds.b and returns both ends.
func (p *mdsPair) connect(t *testing.T) (client, server *Peer) {
	t.Helper()
	client, err := p.b.messenger.DialPeer(daemontest.Bounded(t), p.aAddresses)
	if err != nil {
		t.Fatal(err)
	}
	server, err = p.a.messenger.AcceptPeer(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

func findIno(tid, ino uint64) PeerOutbound {
	return PeerOutbound{Content: &cephmds.PeerMessage{FindIno: &cephmds.FindIno{RequestTID: tid, Ino: ino}}}
}

func nextPeer(t *testing.T, p *Peer) *PeerMessage {
	t.Helper()
	m, err := p.Next(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// installedPeer blocks until p's session is ready (installed) or closed.
func installedPeer(t *testing.T, p *Peer) {
	t.Helper()
	ctx := daemontest.Bounded(t)
	for {
		changed := p.link.Changed()
		if s := p.State(); s.Ready || s.Closed {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("peer session not installed: %+v", p.State())
		}
	}
}

func nextClient(t *testing.T, s *ClientSession) *ClientMessage {
	t.Helper()
	m, err := s.Next(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

//spec:unit MDS daemon peer and client sessions
func TestMDSPeerSessionsIdentifyAuthorizeAndExchange(t *testing.T) {
	p := newMDSPair(t, nil)
	client, server := p.connect(t)

	// Each side's hook saw the session before use (Generation 0).
	dialedSeen, acceptedSeen := p.b.seenPeers(), p.a.seenPeers()
	if len(dialedSeen) != 1 || !dialedSeen[0].Dialed || dialedSeen[0].Generation != 0 || dialedSeen[0].Entity != "" ||
		!slices.Equal(dialedSeen[0].Addresses, p.aAddresses) {
		t.Fatalf("dialed authorization %+v", dialedSeen)
	}
	if len(acceptedSeen) != 1 || acceptedSeen[0].Dialed || acceptedSeen[0].Generation != 0 || acceptedSeen[0].Entity != "mds.b" ||
		acceptedSeen[0].PeerName != 1 || !acceptedSeen[0].Remote.IsValid() || !slices.Equal(acceptedSeen[0].Addresses, p.bAddresses) {
		t.Fatalf("accepted authorization %+v", acceptedSeen)
	}
	dialed, accepted := client.Identity(), server.Identity()
	if !dialed.Dialed || dialed.PeerName != RankNone || dialed.Entity != "" || dialed.GlobalID != 0 || dialed.Generation != 1 ||
		dialed.Features != policy.MDSPeerFeatures || !slices.Equal(dialed.Addresses, p.aAddresses) {
		t.Fatalf("dialed identity %+v", dialed)
	}
	if accepted.Dialed || accepted.PeerName != 1 || accepted.Entity != "mds.b" || accepted.GlobalID != 51 || accepted.SecretID != 5 ||
		accepted.Caps.Text != "allow profile osd" || accepted.Generation != 1 || accepted.PeerRestarted ||
		accepted.Features != policy.MDSPeerFeatures || !slices.Equal(accepted.Addresses, p.bAddresses) {
		t.Fatalf("accepted identity %+v", accepted)
	}
	// DialPeer returns the existing peer.
	if again, err := p.b.messenger.DialPeer(daemontest.Bounded(t), p.aAddresses); err != nil || again != client {
		t.Fatal("second DialPeer", again, err)
	}

	// A cache message delivered decoded and answered in its generation,
	// whatever the exported fields say.
	s, err := client.Send(daemontest.Bounded(t), 1, findIno(7, 0x100))
	if err != nil {
		t.Fatal(err)
	}
	in := nextPeer(t, server)
	if in.Content == nil || in.Content.FindIno == nil || in.Type != ceph.MDSFindInoMessage || in.Generation != 1 ||
		in.Content.FindIno.Ino != 0x100 || in.Content.FindIno.RequestTID != 7 {
		t.Fatalf("find ino %+v", in)
	}
	if err := s.Result(daemontest.Bounded(t)); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.WrittenIn(); !slices.Equal(got, []uint64{1}) || s.AcknowledgedIn() != 1 || s.Generation() != 1 {
		t.Fatal("find ino outcome", got, s.AcknowledgedIn())
	}
	edited := *in
	edited.Generation = 9
	reply := PeerOutbound{Content: &cephmds.PeerMessage{FindInoReply: &cephmds.FindInoReply{RequestTID: 7, Path: cephmds.FilePath{Ino: 1, Path: "dir/file"}}}}
	if _, err := edited.Reply(daemontest.Bounded(t), reply); err != nil {
		t.Fatal(err)
	}
	out := nextPeer(t, client)
	if r := out.Content; r == nil || r.FindInoReply == nil || r.FindInoReply.RequestTID != 7 || r.FindInoReply.Path.Path != "dir/file" {
		t.Fatalf("find ino reply %+v", out)
	}
	if _, err := (&PeerMessage{}).Reply(daemontest.Bounded(t), reply); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("reply to a message never received", err)
	}

	// An MMDSMap is decoded on receipt.
	decoded, err := mdsproto.DecodeMDSMapMessage(testMDSMap(t, 9), 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.Send(daemontest.Bounded(t), 1, PeerOutbound{MDSMap: &PeerMap{FSID: decoded.FSID, Map: decoded.RawMap}}); err != nil {
		t.Fatal(err)
	}
	out = nextPeer(t, client)
	if out.MDSMap == nil || out.Type != ceph.MDSMapMessage || out.MDSMap.Epoch != 9 || out.MDSMap.SourceGeneration != 1 || out.MDSMap.FilesystemID != -1 {
		t.Fatalf("MMDSMap %+v", out)
	}

	// Exactly one field.
	if _, err := client.Send(daemontest.Bounded(t), 1, PeerOutbound{}); !errors.Is(err, cephmds.ErrPeerMessageContent) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("empty outbound", err)
	}
	two := findIno(1, 1)
	two.Raw = &presence.OutboundMessage{Type: 0x99}
	if _, err := client.Send(daemontest.Bounded(t), 1, two); !errors.Is(err, cephmds.ErrPeerMessageContent) {
		t.Fatal("two fields", err)
	}
	// A stale generation, an oversized frame (with its 41-byte header) and
	// a canceled call are refused before any write.
	if _, err := client.Send(daemontest.Bounded(t), 2, findIno(1, 1)); !errors.Is(err, messenger.ErrStaleGeneration) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("stale generation", err)
	}
	huge := PeerOutbound{Raw: &presence.OutboundMessage{Type: 0x99, Version: 1, CompatVersion: 1, Front: make([]byte, 64<<10-41+1)}}
	if _, err := client.Send(daemontest.Bounded(t), 1, huge); !errors.Is(err, messenger.ErrLimitExceeded) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("oversized frame", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.Send(canceled, 1, findIno(1, 1)); !errors.Is(err, context.Canceled) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("canceled send", err)
	}
	// The largest frame is admitted; other types are delivered raw.
	huge.Raw.Front = huge.Raw.Front[:len(huge.Raw.Front)-1]
	if _, err := client.Send(daemontest.Bounded(t), 1, huge); err != nil {
		t.Fatal("largest frame", err)
	}
	in = nextPeer(t, server)
	if in.Type != 0x99 || len(in.Front) != 64<<10-41 || in.Content != nil || in.MDSMap != nil {
		t.Fatalf("raw %d %d", in.Type, len(in.Front))
	}
	if st := p.a.messenger.State(); st.Accepted != 1 || st.Peers != 1 || st.PendingPeers != 0 || st.Refused+st.Failed != 0 {
		t.Fatalf("mds.a state %+v", st)
	}
	if st := p.b.messenger.State(); st.Peers != 1 || st.Accepted != 0 {
		t.Fatalf("mds.b state %+v", st)
	}
}

// A transport break resumes the session: the messages queued across it are
// delivered once and the generation is kept.
//
//spec:unit MDS daemon peer and client sessions
func TestMDSPeerSessionResumesWithoutDuplicates(t *testing.T) {
	p := newMDSPair(t, nil)
	client, server := p.connect(t)
	for i := range uint64(3) {
		if _, err := client.Send(daemontest.Bounded(t), 1, findIno(i+1, i+1)); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			client.Break()
		}
	}
	for i := range uint64(3) {
		in := nextPeer(t, server)
		if in.Content == nil || in.Content.FindIno == nil || in.Content.FindIno.Ino != i+1 || in.Generation != 1 {
			t.Fatalf("message %d after the break: %+v", i, in)
		}
	}
	last, err := client.Send(daemontest.Bounded(t), 1, findIno(4, 4))
	if err != nil {
		t.Fatal(err)
	}
	if in := nextPeer(t, server); in.Content == nil || in.Content.FindIno.Ino != 4 {
		t.Fatalf("after the resumption %+v", in)
	}
	if err := last.Result(daemontest.Bounded(t)); err != nil {
		t.Fatal(err)
	}
	if s := client.State(); s.Generation != 1 || s.Closed {
		t.Fatalf("mds.b after the break %+v", s)
	}
	if s := server.State(); s.Generation != 1 || s.Resets != 0 {
		t.Fatalf("mds.a after the break %+v", s)
	}
	if st := stateAfterHandshakes(t, daemontest.Bounded(t), p.a.messenger); st.Accepted != 1 || st.Continued == 0 {
		t.Fatalf("mds.a state %+v", st)
	}
}

// Delivery can precede the accept handler's accounting. It updates the
// counters and finishes the handshake under the same lock before signaling.
func stateAfterHandshakes(t *testing.T, ctx context.Context, m *Messenger) MessengerState {
	t.Helper()
	for {
		m.mu.Lock()
		pending, changed := m.admission.Handshakes, m.changed
		m.mu.Unlock()
		if pending == 0 {
			return m.State()
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("waiting for handshake accounting: %v, state %+v", ctx.Err(), m.State())
		}
	}
}

// A restarted peer (a new instance at the same address vector, new client
// cookie) continues the session as lossless_peer does: the accepted
// generation increases with PeerRestarted and nothing is published. A
// message queued for the old instance is carried when the new instance's
// global sequence is above the session's and dropped otherwise
// (messenger covers each branch with a fixed one).
//
//spec:unit MDS daemon peer and client sessions
func TestMDSPeerRestartBeginsANewGeneration(t *testing.T) {
	p := newMDSPair(t, nil)
	client, server := p.connect(t)
	if _, err := client.Send(daemontest.Bounded(t), 1, findIno(1, 1)); err != nil {
		t.Fatal(err)
	}
	nextPeer(t, server)
	_ = p.b.messenger.Close()
	if _, err := client.Send(daemontest.Bounded(t), 1, findIno(2, 2)); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send on a closed messenger", err)
	}
	if _, err := client.Next(daemontest.Bounded(t)); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("next on a closed messenger", err)
	}
	// mds.a queues for mds.b while it is down; its reconnects fail.
	carried, err := server.Send(daemontest.Bounded(t), 1, findIno(5, 5))
	if err != nil {
		t.Fatal(err)
	}

	p.startB(t)
	restarted, err := p.b.messenger.DialPeer(daemontest.Bounded(t), p.aAddresses)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-carried.Done():
	case <-daemontest.Bounded(t).Done():
		t.Fatal("the carried send has no outcome")
	}
	// The identity of the new generation is published when mds.a installs
	// the session after writing SERVER_IDENT, which DialPeer may return
	// before.
	installedPeer(t, server)
	id := server.Identity()
	if id.Generation != 2 || !id.PeerRestarted || id.Entity != "mds.b" {
		t.Fatalf("identity after the restart %+v", id)
	}
	written, _ := carried.WrittenIn()
	switch state, cause := carried.State(); state {
	case messenger.SendAcknowledged:
		in := nextPeer(t, restarted)
		if in.Content == nil || in.Content.FindIno.Ino != 5 || in.Generation != 1 {
			t.Fatalf("carried message %+v", in)
		}
		if carried.Generation() != 1 || carried.AcknowledgedIn() != 2 || !slices.Equal(written, []uint64{2}) && !slices.Equal(written, []uint64{1, 2}) {
			t.Fatal("carried outcome", written, carried.AcknowledgedIn())
		}
		if s := server.State(); s.Resets != 0 {
			t.Fatalf("carried across a reset %+v", s)
		}
	case messenger.SendNotSent, messenger.SendUncertain:
		if !errors.Is(cause, messenger.ErrPeerReset) || carried.AcknowledgedIn() != 0 || (state == messenger.SendNotSent) != (len(written) == 0) {
			t.Fatal("dropped outcome", state, cause, written)
		}
		if s := server.State(); s.Resets != 1 {
			t.Fatalf("dropped without a reset %+v", s)
		}
	default:
		t.Fatal("outcome", state, cause)
	}
	if _, err := server.Send(daemontest.Bounded(t), 1, findIno(6, 6)); !errors.Is(err, messenger.ErrStaleGeneration) {
		t.Fatal("send for the replaced generation", err)
	}
	if _, err := server.Send(daemontest.Bounded(t), 2, findIno(7, 7)); err != nil {
		t.Fatal(err)
	}
	for {
		in := nextPeer(t, restarted)
		if in.Content != nil && in.Content.FindIno.Ino == 7 {
			break
		}
	}
	if st := stateAfterHandshakes(t, daemontest.Bounded(t), p.a.messenger); st.Accepted != 1 || st.Continued != 1 || st.Peers != 1 {
		t.Fatalf("mds.a state %+v", st)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.a.messenger.AcceptPeer(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("a continued peer was published", err)
	}
}

// A message buffered from an earlier session reports the identity it
// arrived with, even after a new instance of the peer, under another
// messenger name, replaced that session.
//
//spec:unit MDS daemon peer and client sessions
func TestMDSPeerMessageKeepsItsArrivalIdentity(t *testing.T) {
	p := newMDSPair(t, nil)
	client, server := p.connect(t)
	sent, err := client.Send(daemontest.Bounded(t), 1, findIno(1, 1))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-sent.Done():
	case <-daemontest.Bounded(t).Done():
		t.Fatal("the send has no outcome")
	}
	if state, cause := sent.State(); state != messenger.SendAcknowledged {
		t.Fatal("first send", state, cause)
	}
	_ = p.b.messenger.Close()
	// mds.a queues for mds.b while it is down, so its session is
	// reconnecting rather than live when the new instance connects.
	if _, err := server.Send(daemontest.Bounded(t), 1, findIno(9, 9)); err != nil {
		t.Fatal(err)
	}
	for {
		changed := server.link.Changed()
		if !server.link.State().Ready {
			break
		}
		select {
		case <-changed:
		case <-daemontest.Bounded(t).Done():
			t.Fatal("mds.a kept the closed instance's transport")
		}
	}
	p.startB(t)
	if err := p.b.daemon.SetMessengerName(2); err != nil {
		t.Fatal(err)
	}
	if _, err := p.b.messenger.DialPeer(daemontest.Bounded(t), p.aAddresses); err != nil {
		t.Fatal(err)
	}
	for {
		changed := server.link.Changed()
		id := server.Identity()
		if id.Generation == 2 && id.PeerName == 2 {
			break
		}
		select {
		case <-changed:
		case <-daemontest.Bounded(t).Done():
			t.Fatalf("the peer did not reach its new session: %+v", id)
		}
	}
	in := nextPeer(t, server)
	if in.Content == nil || in.Content.FindIno.Ino != 1 || in.Generation != 1 {
		t.Fatalf("buffered message %+v", in)
	}
	if id := in.Identity; id.Generation != 1 || id.PeerName != 1 || id.Entity != "mds.b" || !slices.Equal(id.Addresses, p.bAddresses) {
		t.Fatalf("arrival identity %+v", id)
	}
}

// A cache message the pinned encoder would not write is refused on
// receipt: not acknowledged, and the peer ends wrapping
// message.ErrFrame. The sender's handle is uncertain.
//
//spec:unit MDS daemon peer and client sessions
func TestMDSPeerRefusesMalformedMessages(t *testing.T) {
	p := newMDSPair(t, nil)
	client, server := p.connect(t)
	if _, err := client.Send(daemontest.Bounded(t), 1, findIno(1, 1)); err != nil {
		t.Fatal(err)
	}
	front := wire.Encoder{}
	front.U64(1)
	front.U64(1)
	bad, err := client.Send(daemontest.Bounded(t), 1, PeerOutbound{Raw: &presence.OutboundMessage{Type: ceph.MDSFindInoMessage, Version: 2, CompatVersion: 1, Front: front.Data}})
	if err != nil {
		t.Fatal(err)
	}
	if in := nextPeer(t, server); in.Content == nil {
		t.Fatalf("first message %+v", in)
	}
	_, err = server.Next(daemontest.Bounded(t))
	if !errors.Is(err, ErrPeerExpired) || !errors.Is(err, message.ErrFrame) || !errors.Is(err, cephmds.ErrPeerMessageVersion) {
		t.Fatal("refused message", err)
	}
	var unknown *messenger.OutcomeUnknownError
	if err := bad.Result(daemontest.Bounded(t)); !errors.As(err, &unknown) {
		t.Fatal("refused message outcome", err)
	}
}

// MarkDown ends the session with an address vector at once; a later
// connection from it begins a new session.
//
//spec:unit MDS daemon peer and client sessions
func TestMDSPeerMarkDown(t *testing.T) {
	p := newMDSPair(t, nil)
	client, server := p.connect(t)
	if p.a.messenger.MarkDown(testMDSAddresses) {
		t.Fatal("an unknown address vector was marked down")
	}
	if !p.a.messenger.MarkDown(p.bAddresses) {
		t.Fatal("the peer was not marked down")
	}
	select {
	case <-server.Done():
	case <-daemontest.Bounded(t).Done():
		t.Fatal("MarkDown left the peer open")
	}
	if _, err := server.Next(daemontest.Bounded(t)); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, ErrMarkedDown) {
		t.Fatal("next after MarkDown", err)
	}
	if _, err := server.Send(daemontest.Bounded(t), 1, findIno(1, 1)); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send after MarkDown", err)
	}
	if p.a.messenger.MarkDown(p.bAddresses) {
		t.Fatal("a closed peer was marked down again")
	}
	// mds.b's session is reset; its next message begins a new session at
	// mds.a.
	var fresh *Peer
	retry := daemontest.Bounded(t)
	for fresh == nil {
		_, _ = client.Send(retry, client.Identity().Generation, findIno(2, 2))
		ctx, cancel := context.WithTimeout(retry, 200*time.Millisecond)
		fresh, _ = p.a.messenger.AcceptPeer(ctx)
		cancel()
		if fresh == nil && retry.Err() != nil {
			t.Fatal("no new session after MarkDown", retry.Err())
		}
	}
	if fresh == server || fresh.Identity().Generation != 1 || fresh.Identity().Entity != "mds.b" {
		t.Fatalf("new session %+v", fresh.Identity())
	}
	if s := client.State(); s.Generation < 2 || s.Resets == 0 {
		t.Fatalf("mds.b after MarkDown %+v", s)
	}
}

// A messenger-name change closes every MDS-peer session; setting the
// current name closes nothing.
//
//spec:unit MDS daemon peer and client sessions
func TestMDSMessengerRenameClosesPeers(t *testing.T) {
	p := newMDSPair(t, nil)
	_, server := p.connect(t)
	if err := p.a.daemon.SetMessengerName(RankNone); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Send(daemontest.Bounded(t), 1, findIno(1, 1)); err != nil {
		t.Fatal("the current name closed the peer", err)
	}
	if err := p.a.daemon.SetMessengerName(0); err != nil {
		t.Fatal(err)
	}
	select {
	case <-server.Done():
	case <-daemontest.Bounded(t).Done():
		t.Fatal("the rename left the peer open")
	}
	if !errors.Is(server.Err(), ErrMessengerRenamed) {
		t.Fatal("rename cause", server.Err())
	}
}

// The send queue of a peer that is down is bounded.
//
//spec:unit MDS daemon peer and client sessions
func TestMDSPeerQueueIsBounded(t *testing.T) {
	p := newMDSPair(t, func(o *MessengerOptions) { o.MaxQueuedMessages = 2 })
	_, server := p.connect(t)
	_ = p.b.messenger.Close()
	for i := range uint64(2) {
		if _, err := server.Send(daemontest.Bounded(t), 1, findIno(i, i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := server.Send(daemontest.Bounded(t), 1, findIno(3, 3)); !errors.Is(err, messenger.ErrLimitExceeded) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send beyond the queue bound", err)
	}
}

// mdsMessengerClient is the repository's Go client (client.test, global ID
// 42) whose MDS service ticket mds.a verifies; MDS endpoints are dialed on
// the loopback.
func mdsMessengerClient(t *testing.T, cephfs bool) *control.Client {
	t.Helper()
	options := controltest.Options(t, 20, [16]byte{1})
	options.EnableMDS, options.EnableCephFS, options.MaxMDSConnections, options.MaxInFlight = true, cephfs, 2, 4
	tickets := mdsServiceTickets([]uint32{ceph.EntityTypeMgr, ceph.EntityTypeMDS}, ceph.EntityTypeClient, "test", 42)
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if endpoint == daemontest.FakeMonEndpoint {
			client, server := net.Pipe()
			clienttest.MDSMonitorUntilDisconnect(t, server, clienttest.Peer{Role: 1, ClientID: 42, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeMDS, ExtraTickets: tickets})
			return client, nil
		}
		var dialer net.Dialer
		return dialer.DialContext(ctx, network, endpoint)
	}
	c, err := control.Dial(daemontest.Bounded(t), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// startMDSServer starts mds.a holding rank 0, the target the Go client
// checks its SERVER_IDENT against.
func startMDSServer(t *testing.T) (*mdsNode, mdsclient.Target) {
	t.Helper()
	bound, addresses := listenMDS(t, 31)
	n := startMDSNode(t, "a", 50, addresses, bound, nil)
	if err := n.daemon.SetMessengerName(0); err != nil {
		t.Fatal(err)
	}
	return n, mdsclient.Target{FilesystemID: 7, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", addresses[0].Endpoint, addresses[0].Nonce)}
}

var mdsTestOpenFeatures = []byte{0xff, 0xff, 0xff, 0, 0, 0, 0, 0}

//spec:unit MDS daemon peer and client sessions
func TestMDSClientSessionServesTheGoCephFSClient(t *testing.T) {
	n, target := startMDSServer(t)
	c := mdsMessengerClient(t, true)
	ctx := daemontest.Bounded(t)
	m, err := mdsclient.Open(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	s, err := n.messenger.AcceptClient(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id := s.Identity()
	nonce := c.Snapshot().AddressNonce
	if id.Entity != "client.test" || id.GlobalID != 42 || id.SecretID != 5 || id.Generation != 1 || id.PeerRestarted ||
		len(id.Addresses) != 1 || id.Addresses[0].Nonce != nonce ||
		id.Features&policy.MDSClientContentFeatures != policy.MDSClientContentFeatures {
		t.Fatalf("client identity %+v", id)
	}
	if seen := n.seenClients(); len(seen) != 1 || seen[0].Generation != 0 || seen[0].Entity != "client.test" || !seen[0].Remote.IsValid() {
		t.Fatalf("authorized clients %+v", seen)
	}

	// Session open: the client's REQUEST_OPEN is decoded with the session's
	// features and answered by OPEN on the generation it arrived in.
	pending := clienttest.Go(func() (*mdsclient.Session, error) {
		return m.OpenSession(ctx, mdsclient.SessionOptions{RenewInterval: time.Hour})
	})
	in := nextClient(t, s)
	if in.Session == nil || in.Session.Op != cephmds.SessionRequestOpen || in.Generation != 1 || in.Identity.Entity != "client.test" {
		t.Fatalf("REQUEST_OPEN %+v", in)
	}
	open := cephmds.ClientOutbound{Session: &cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: mdsTestOpenFeatures, OldestClientTID: mdsproto.NoOldestClientTID}}
	if _, err := in.Reply(ctx, open); err != nil {
		t.Fatal(err)
	}
	opened := <-pending
	if opened.Err != nil {
		t.Fatal(opened.Err)
	}
	if renew := nextClient(t, s); renew.Session == nil || renew.Session.Op != cephmds.SessionRequestRenewCaps {
		t.Fatalf("first renewal %+v", renew)
	}

	// A request answered by its TID.
	call, err := opened.Value.Submit(ctx, mdsclient.Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 1}})
	if err != nil {
		t.Fatal(err)
	}
	in = nextClient(t, s)
	if in.Request == nil || in.Request.Op != cephmds.OpGetattr || in.Transaction != call.Transaction() {
		t.Fatalf("request %+v", in)
	}
	if _, err := in.Reply(ctx, cephmds.ClientOutbound{TID: in.Transaction, Reply: &cephmds.ClientReply{ReplyHead: cephmds.ReplyHead{Op: cephmds.OpGetattr, Result: -2, Safe: true}}}); err != nil {
		t.Fatal(err)
	}
	if reply, err := call.WaitSafe(ctx); err != nil || reply.Result != -2 {
		t.Fatal("reply", reply, err)
	}

	// A broken transport: the session stays in standby and the client
	// resumes it; its next request is delivered once in generation 1.
	s.Break()
	call, err = opened.Value.Submit(ctx, mdsclient.Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 2}})
	if err != nil {
		t.Fatal(err)
	}
	in = nextClient(t, s)
	if in.Request == nil || in.Request.Path.Ino != 2 || in.Generation != 1 || in.Transaction != call.Transaction() {
		t.Fatalf("request after the break %+v", in)
	}
	if _, err := in.Reply(ctx, cephmds.ClientOutbound{TID: in.Transaction, Reply: &cephmds.ClientReply{ReplyHead: cephmds.ReplyHead{Op: cephmds.OpGetattr, Safe: true}}}); err != nil {
		t.Fatal(err)
	}
	if reply, err := call.WaitSafe(ctx); err != nil || reply.Result != 0 {
		t.Fatal("reply after the break", reply, err)
	}
	if st := s.State(); st.Generation != 1 || st.Resumes == 0 || st.Resets != 0 || m.Resumes() != 1 {
		t.Fatalf("after the resumption %+v %d", st, m.Resumes())
	}
	if st := stateAfterHandshakes(t, ctx, n.messenger); st.Accepted != 1 || st.Clients != 1 || st.Continued == 0 {
		t.Fatalf("messenger state %+v", st)
	}

	// ceph tell mds.<rank> over the CLIENT session.
	type result struct {
		r   mdsclient.CommandResult
		err error
	}
	done := make(chan result, 1)
	go func() {
		r, err := m.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"session ls"}`), Input: []byte("in")})
		done <- result{r, err}
	}()
	in = nextClient(t, s)
	if in.Command == nil || in.Type != ceph.TellCommandMessage || !slices.Equal(in.Command.Command, []string{`{"prefix":"session ls"}`}) ||
		string(in.Command.Input) != "in" || in.Command.Transaction != in.Transaction {
		t.Fatalf("MCommand %+v", in)
	}
	refused, stop := context.WithCancel(ctx)
	stop()
	if _, err := in.Command.Reply(refused, 0, "", nil); !errors.Is(err, context.Canceled) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("canceled reply", err)
	}
	if _, err := in.Command.Reply(ctx, 0, "", []byte("[]")); err != nil {
		t.Fatal(err)
	}
	duplicate := *in.Command
	if _, err := duplicate.Reply(ctx, 0, "", nil); !errors.Is(err, presence.ErrReplyDuplicate) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("duplicate command reply", err)
	}

	if got := <-done; got.err != nil || string(got.r.Data) != "[]" {
		t.Fatal("command result", got.r, got.err)
	}

	// Outbound content is checked against the session's features before
	// any write.
	if _, err := s.Send(ctx, 1, cephmds.ClientOutbound{}); !errors.Is(err, cephmds.ErrServerMessageContent) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("empty outbound", err)
	}
	if _, err := s.Send(ctx, 2, open); !errors.Is(err, messenger.ErrStaleGeneration) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("stale generation", err)
	}

	// Closing the session resets it: the client's resumption is answered
	// with a full SESSION_RESET and its handle ends.
	_ = s.Close()
	if _, err := s.Next(ctx); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("next after Close", err)
	}
	select {
	case <-m.Done():
	case <-ctx.Done():
		t.Fatal("the client survived a full reset")
	}
}

// The reconnect version check: a reconnect of the generation an OPEN was
// sent in must have the header version that OPEN's CephFS features select;
// a refused OPEN leaves the previous record.
//
//spec:unit MDS daemon peer and client sessions
func TestMDSClientSessionChecksTheReconnectVersion(t *testing.T) {
	n, target := startMDSServer(t)
	c := mdsMessengerClient(t, true)
	ctx := daemontest.Bounded(t)
	m, err := mdsclient.Open(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	s, err := n.messenger.AcceptClient(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id := s.link.Identity()
	v5, err := mdsproto.EncodeReconnect(nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	v3 := message.Message{Type: ceph.ClientReconnectMessage, Priority: 127, Version: 3, CompatVersion: 3, Data: []byte{0, 0, 0, 0}}
	check := func(m message.Message, generation uint64) error {
		// A stock client also offers MDSENC, under which a v3 reconnect
		// decodes; the Go client does not.
		cid := id
		cid.Generation, cid.Features = generation, id.Features|1<<29
		_, err := n.messenger.decodeClient(s.link, cid, m)
		return err
	}
	// Before any OPEN neither version is checked.
	if check(v5, 1) != nil || check(v3, 1) != nil {
		t.Fatal("a reconnect checked before any OPEN", check(v5, 1), check(v3, 1))
	}
	pending := clienttest.Go(func() (*mdsclient.Session, error) {
		return m.OpenSession(ctx, mdsclient.SessionOptions{RenewInterval: time.Hour})
	})
	in := nextClient(t, s)
	if _, err := in.Reply(ctx, cephmds.ClientOutbound{Session: &cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: mdsTestOpenFeatures, OldestClientTID: mdsproto.NoOldestClientTID}}); err != nil {
		t.Fatal(err)
	}
	if opened := <-pending; opened.Err != nil {
		t.Fatal(opened.Err)
	}
	// MULTI_RECONNECT was advertised: 5 is admitted, 3 refused, and another
	// generation (a failover's) is not checked.
	if err := check(v5, 1); err != nil {
		t.Fatal("v5 reconnect", err)
	}
	if err := check(v3, 1); !errors.Is(err, cephmds.ErrServerMessageVersion) || !errors.Is(err, message.ErrFrame) {
		t.Fatal("v3 reconnect after MULTI_RECONNECT", err)
	}
	if err := check(v3, 2); err != nil {
		t.Fatal("reconnect of another generation", err)
	}
	// A refused OPEN without MULTI_RECONNECT leaves the record.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	without := cephmds.ClientOutbound{Session: &cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: []byte{0xff, 0x0f, 0, 0, 0, 0, 0, 0}, OldestClientTID: mdsproto.NoOldestClientTID}}
	if _, err := s.Send(canceled, 1, without); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("canceled OPEN", err)
	}
	if err := check(v3, 1); !errors.Is(err, cephmds.ErrServerMessageVersion) {
		t.Fatal("a refused OPEN replaced the record", err)
	}
	// A sent one replaces it: now 3 is admitted and 5 refused.
	if _, err := s.Send(ctx, 1, without); err != nil {
		t.Fatal(err)
	}
	if err := check(v3, 1); err != nil {
		t.Fatal("v3 reconnect without MULTI_RECONNECT", err)
	}
	if err := check(v5, 1); !errors.Is(err, cephmds.ErrServerMessageVersion) {
		t.Fatal("v5 reconnect without MULTI_RECONNECT", err)
	}
}

// The messenger binds HELLO, ticket and CLIENT_IDENT: the ticket's entity
// type is HELLO's, and a CLIENT's (or MGR's) CLIENT_IDENT name is its
// ticket's global ID; a SESSION_RECONNECT (no target) and an MDS peer's
// name are not bound.
//
//spec:unit MDS daemon peer and client sessions
func TestMDSMessengerChecksPeerIdentity(t *testing.T) {
	if err := mdsCheckIdentity(messenger.AcceptedPeer{PeerType: uint8(ceph.EntityTypeClient), Auth: policy.TicketAuth(cephx.PeerTicket{EntityType: uint32(uint8(ceph.EntityTypeMDS))})}); !errors.Is(err, messenger.ErrPeerIdentity) {
		t.Fatal("ticket of another entity type", err)
	}
	bound := messenger.AcceptedPeer{PeerType: uint8(ceph.EntityTypeClient), PeerID: 9, Auth: policy.TicketAuth(cephx.PeerTicket{EntityType: uint32(uint8(ceph.EntityTypeClient)), GlobalID: 42}),
		Target: ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:6800")}}
	if err := mdsCheckIdentity(bound); !errors.Is(err, messenger.ErrPeerIdentity) {
		t.Fatal("CLIENT_IDENT name other than the ticket's global ID", err)
	}
	bound.PeerType, bound.Auth = uint8(ceph.EntityTypeMgr), policy.TicketAuth(cephx.PeerTicket{EntityType: uint32(uint8(ceph.EntityTypeMgr)), GlobalID: 42})
	if err := mdsCheckIdentity(bound); !errors.Is(err, messenger.ErrPeerIdentity) {
		t.Fatal("MGR CLIENT_IDENT name other than the ticket's global ID", err)
	}
	bound.PeerID = 42
	if err := mdsCheckIdentity(bound); err != nil {
		t.Fatal(err)
	}
	reconnect := messenger.AcceptedPeer{PeerType: uint8(ceph.EntityTypeClient), Auth: policy.TicketAuth(cephx.PeerTicket{EntityType: uint32(uint8(ceph.EntityTypeClient)), GlobalID: 42})}
	if err := mdsCheckIdentity(reconnect); err != nil {
		t.Fatal("reconnect", err)
	}
	peer := messenger.AcceptedPeer{PeerType: uint8(ceph.EntityTypeMDS), PeerID: 1, Auth: policy.TicketAuth(cephx.PeerTicket{EntityType: uint32(uint8(ceph.EntityTypeMDS)), GlobalID: 51}), Target: bound.Target}
	if err := mdsCheckIdentity(peer); err != nil {
		t.Fatal("MDS peer", err)
	}
	osd := messenger.AcceptedPeer{PeerType: 4, Auth: policy.TicketAuth(cephx.PeerTicket{EntityType: 4})}
	if err := mdsCheckIdentity(osd); !errors.Is(err, messenger.ErrPeerIdentity) {
		t.Fatal("OSD peer", err)
	}
}

//spec:unit MDS daemon peer and client sessions
func TestMDSMessengerValidatesItsOptions(t *testing.T) {
	bound, addresses := listenMDS(t, 31)
	n := startMDSNode(t, "a", 50, addresses, bound, nil)
	d := n.daemon
	_ = n.messenger.Close()
	if _, err := n.messenger.DialPeer(daemontest.Bounded(t), addresses); err == nil {
		t.Fatal("DialPeer on a closed messenger")
	}
	if _, err := n.messenger.AcceptClient(daemontest.Bounded(t)); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("AcceptClient on a closed messenger", err)
	}
	for name, options := range map[string]MessengerOptions{
		"frame":       {MaxFrameSize: 512},
		"handshakes":  {MaxHandshakes: 2000},
		"peers":       {MaxPeers: -1},
		"clients":     {MaxClients: 1 << 20},
		"commands":    {MaxCommandPeers: -1},
		"pending":     {MaxPeers: 1, MaxPendingPeers: 2},
		"pending cl":  {MaxClients: 1, MaxPendingClients: 2},
		"pending cmd": {MaxCommandPeers: 1, MaxPendingCommandPeers: 2},
		"buffered":    {MaxBufferedMessages: 5000},
		"bytes":       {MaxBufferedBytes: 100},
		"queue":       {MaxQueuedMessages: 1 << 20},
		"timeout":     {HandshakeTimeout: -1},
		"keepalive":   {KeepaliveInterval: 1e9, KeepaliveTimeout: 1e9},
		"mode":        {ConnectionMode: 9},
	} {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		options.Listener = listener
		if _, err := d.Serve(options); err == nil {
			t.Fatal(name, "accepted")
		}
		if _, err := listener.Accept(); err == nil {
			t.Fatal(name, "left the listener open")
		}
	}
	if _, err := d.Serve(MessengerOptions{}); err == nil {
		t.Fatal("no listener accepted")
	}
	// The daemon serves one messenger at a time.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	again, err := d.Serve(MessengerOptions{Listener: listener})
	if err != nil {
		t.Fatal("Serve after Close", err)
	}
	defer cleanuptest.Close(again)
	second, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Serve(MessengerOptions{Listener: second}); err == nil {
		t.Fatal("a second messenger served")
	}
	for name, vector := range map[string][]ceph.Address{
		"empty":       nil,
		"no msgr2":    {{Type: 1, Endpoint: addresses[0].Endpoint}},
		"unspecified": {{Type: 2, Endpoint: netip.MustParseAddrPort("0.0.0.0:6800")}},
		"port 0":      {{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:0")}},
		"too long":    slices.Repeat(addresses, 17),
	} {
		if _, err := again.DialPeer(daemontest.Bounded(t), vector); err == nil || !strings.Contains(err.Error(), "address vector") {
			t.Fatal(name, "DialPeer", err)
		}
	}
}

// Admission: a hook's refusal ends a dialed peer and refuses an accepted
// CLIENT before SERVER_IDENT, and sessions beyond MaxClients are refused.
//
//spec:unit MDS daemon peer and client sessions
func TestMDSMessengerAdmission(t *testing.T) {
	n, target := startMDSServer(t)
	refused := errors.New("not this one")
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	unused := daemontest.UnusedAddress(t, 78)
	c := startMDSNode(t, "c", 52, []ceph.Address{{Type: 2, Nonce: unused.Nonce, Endpoint: unused.Endpoint}}, bound, func(o *MessengerOptions) {
		o.AuthorizePeer = func(context.Context, PeerIdentity) error { return refused }
	})
	if _, err := c.messenger.DialPeer(daemontest.Bounded(t), n.addresses); !errors.Is(err, ErrPeerDenied) || !errors.Is(err, refused) {
		t.Fatal("refused dialed peer", err)
	}
	if st := c.messenger.State(); st.Peers != 0 {
		t.Fatalf("a refused peer stayed %+v", st)
	}

	// No AuthorizeClient: every CLIENT is refused.
	bound, addresses := listenMDS(t, 32)
	closed := startMDSNode(t, "d", 53, addresses, bound, func(o *MessengerOptions) { o.AuthorizeClient = nil })
	if err := closed.daemon.SetMessengerName(0); err != nil {
		t.Fatal(err)
	}
	if _, err := mdsclient.Open(daemontest.Bounded(t), mdsMessengerClient(t, true), mdsclient.Target{FilesystemID: 7, Address: fmt.Sprintf("v2:%s/32", addresses[0].Endpoint)}); err == nil {
		t.Fatal("client admitted without AuthorizeClient")
	}
	if r, err := closed.messenger.WaitRefusal(daemontest.Bounded(t), 0); err != nil || !r.Refused || !errors.Is(r.Err, ErrPeerDenied) || r.Entity != "client.test" {
		t.Fatal("refusal", r, err)
	}

	// MaxClients 2 and MaxPendingClients 1: a client is refused while one
	// is pending, and while two are open.
	bound, addresses = listenMDS(t, 33)
	limited := startMDSNode(t, "e", 54, addresses, bound, func(o *MessengerOptions) { o.MaxClients, o.MaxPendingClients = 2, 1 })
	if err := limited.daemon.SetMessengerName(0); err != nil {
		t.Fatal(err)
	}
	target = mdsclient.Target{FilesystemID: 7, Address: fmt.Sprintf("v2:%s/33", addresses[0].Endpoint)}
	var after uint64
	admit := func(want bool) {
		t.Helper()
		_, err := mdsclient.Open(daemontest.Bounded(t), mdsMessengerClient(t, true), target)
		if want {
			if err != nil {
				t.Fatal(err)
			}
			return
		}
		if err == nil {
			t.Fatal("client beyond the bounds admitted")
		}
		r, err := limited.messenger.WaitRefusal(daemontest.Bounded(t), after)
		if err != nil || !errors.Is(r.Err, ErrSessionLimit) {
			t.Fatal("refusal", r, err)
		}
		after = r.Sequence
	}
	admit(true)
	admit(false) // one pending
	if _, err := limited.messenger.AcceptClient(daemontest.Bounded(t)); err != nil {
		t.Fatal(err)
	}
	admit(true)
	if _, err := limited.messenger.AcceptClient(daemontest.Bounded(t)); err != nil {
		t.Fatal(err)
	}
	admit(false) // two open
	if st := limited.messenger.State(); st.Clients != 2 || st.PendingClients != 0 || st.Accepted != 2 || st.Refused != 2 {
		t.Fatalf("limited state %+v", st)
	}
}

// Link.Send checks Err after the OPEN has published its selector.
type openAdmissionContext struct {
	context.Context
	once            sync.Once
	arrived, resume chan struct{}
}

func (c *openAdmissionContext) Err() error {
	c.once.Do(func() {
		close(c.arrived)
		select {
		case <-c.resume:
		case <-c.Done():
		}
	})
	return c.Context.Err()
}

//spec:unit MDS daemon peer and client sessions
func TestMDSOpenRollbackAfterCleanup(t *testing.T) {
	for _, prior := range []bool{false, true} {
		t.Run(fmt.Sprintf("prior=%t", prior), func(t *testing.T) {
			node, target := startMDSServer(t)
			n := node.messenger
			client := mdsMessengerClient(t, true)
			ctx := daemontest.Bounded(t)
			if _, err := mdsclient.Open(ctx, client, target); err != nil {
				t.Fatal(err)
			}
			s, err := n.AcceptClient(ctx)
			if err != nil {
				t.Fatal(err)
			}
			l := s.link
			gen := l.Identity().Generation
			if prior {
				n.recordMu.Lock()
				n.reconnect[l] = mdsReconnectRecord{generation: gen}
				n.recordMu.Unlock()
			}
			gate := &openAdmissionContext{Context: ctx, arrived: make(chan struct{}), resume: make(chan struct{})}
			release := sync.OnceFunc(func() { close(gate.resume) })
			defer release()
			result := clienttest.Go(func() (presence.Send, error) {
				return s.Send(gate, gen, cephmds.ClientOutbound{Session: &cephmds.ClientSession{
					Op: cephmds.SessionOpen, SupportedFeatures: mdsTestOpenFeatures, OldestClientTID: mdsproto.NoOldestClientTID,
				}})
			})
			select {
			case <-gate.arrived:
			case <-ctx.Done():
				t.Fatal("OPEN never reached admission")
			}
			n.recordMu.Lock()
			record := n.reconnect[l]
			n.recordMu.Unlock()
			if !slices.Equal(record.features, mdsTestOpenFeatures) {
				t.Fatal("missing provisional selector")
			}
			l.Close()
			for {
				n.mu.Lock()
				session, changed := n.sessions[l], n.changed
				n.mu.Unlock()
				if session == nil {
					break
				}
				select {
				case <-changed:
				case <-ctx.Done():
					t.Fatal("session cleanup stalled")
				}
			}
			release()
			select {
			case r := <-result:
				if !errors.Is(r.Err, messenger.ErrNotSent) || !errors.Is(r.Err, messenger.ErrClosed) {
					t.Fatal("closed OPEN", r.Err)
				}
			case <-ctx.Done():
				t.Fatal("OPEN rollback stalled")
			}
			n.recordMu.Lock()
			_, retained := n.reconnect[l]
			n.recordMu.Unlock()
			if retained {
				t.Fatal("rollback restored a closed link after cleanup")
			}
		})
	}
}
