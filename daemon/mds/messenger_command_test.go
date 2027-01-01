package mds

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The MDS messenger's MGR command path: a MGR peer with an MDS service
// ticket gets a lossy command session whose MCommand is decoded and
// answered; other peers of that path are refused.
func TestMDSMessengerCommandPathAnswersTellAndDeliversOtherTypesRaw(t *testing.T) {
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := bound.Addr().(*net.TCPAddr).AddrPort()
	address := ceph.Address{Type: 2, Nonce: 31, Endpoint: endpoint}
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, func(o *Options) {
		o.Addresses = []ceph.Address{{Type: 2, Nonce: 31, Endpoint: endpoint}}
	})
	f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if err := d.SetMessengerName(3); err != nil {
		t.Fatal(err)
	}
	var seen []presence.PeerIdentity
	var mu sync.Mutex
	n, err := d.Serve(MessengerOptions{
		Listener:        bound,
		AuthorizeClient: func(context.Context, ClientIdentity) error { return nil },
		AuthorizeCommand: func(_ context.Context, id presence.PeerIdentity) error {
			mu.Lock()
			seen = append(seen, id)
			mu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ring, _ := clienttest.CredentialKey(t)
	dial := func(c daemontest.OSDPeerConfig) (*daemontest.OSDPeer, error) {
		c.SecretID, c.RingKey, c.Target, c.Service, c.Required = 6, cephx.FromKey(ring), address, ceph.EntityTypeMDS, messenger.RequiredFeatures
		return daemontest.DialOSDPeer(t, endpoint.String(), c)
	}
	// An OSD is not a peer of the MDS messenger, a ticket for the MGR
	// service does not verify against the MDS secrets, and CLIENT sessions
	// require both a clear lossy flag and a nonzero cookie.
	if _, err := dial(daemontest.OSDPeerConfig{Osd: 2, GlobalID: 700}); err == nil {
		t.Fatal("OSD peer admitted")
	}
	if _, err := daemontest.DialOSDPeer(t, endpoint.String(), daemontest.OSDPeerConfig{PeerType: uint8(ceph.EntityTypeMgr), GlobalID: 701, SecretID: 6, RingKey: cephx.FromKey(ring), Target: address, Required: messenger.RequiredFeatures}); err == nil {
		t.Fatal("MGR-service ticket admitted")
	}
	if _, err := dial(daemontest.OSDPeerConfig{Client: true, GlobalID: 702, Cookie: 1}); err == nil {
		t.Fatal("lossy CLIENT admitted")
	}
	if _, err := dial(daemontest.OSDPeerConfig{Client: true, GlobalID: 703, Lossless: true}); err == nil {
		t.Fatal("CLIENT with zero cookie admitted")
	}
	peerMGR, err := dial(daemontest.OSDPeerConfig{PeerType: uint8(ceph.EntityTypeMgr), GlobalID: 99})
	if err != nil {
		r, _ := n.WaitRefusal(ctx, 4)
		t.Fatal(err, r)
	}
	defer cleanuptest.Close(peerMGR.Conn)
	server := wire.NewDecoder(peerMGR.Server.Segments[0])
	codec.DecodeAddresses(server)
	if name := server.U64(); name != 3 {
		t.Fatal("SERVER_IDENT names the messenger name", name)
	}
	server.U64()
	if supported := server.U64(); supported != policy.MDSCommandMgrFeatures {
		t.Fatalf("SERVER_IDENT features %#x", supported)
	}

	peer, err := n.AcceptCommand(ctx)
	if err != nil {
		t.Fatal(err)
	}
	remote := peerMGR.Conn.LocalAddr().(*net.TCPAddr).AddrPort()
	if id := peer.Identity(); id.Remote != remote || id.Entity != "mgr.x" || id.MgrGlobalID != 3 || id.GlobalID != 99 {
		t.Fatalf("peer identity %+v", id)
	}
	if err := peer.Configure(ctx, cephmgr.MgrConfigureData{StatsPeriod: 5}); err == nil {
		t.Fatal("MMgrConfigure sent to an MDS command peer")
	}
	tell := command.TellCommand([16]byte{1}, []string{`{"prefix":"session ls"}`}, []byte("in"))
	tell.Transaction, tell.Sequence = 12, 1
	if err := peerMGR.W.Write(transport.MessageFrame(tell)); err != nil {
		t.Fatal(err)
	}
	openFront := wire.Encoder{}
	openFront.String("x")
	peerMGR.Send(t, 2, ceph.MgrOpenMessage, openFront.Data)
	in, err := peer.Next(ctx)
	if err != nil || in.Command == nil || in.Command.Family != ceph.TellCommandMessage || in.Command.Transaction != 12 || !reflect.DeepEqual(in.Command.Command, []string{`{"prefix":"session ls"}`}) || string(in.Command.Input) != "in" {
		t.Fatalf("MCommand %+v %v", in, err)
	}
	if err := in.Command.Reply(ctx, -13, "denied", []byte("out")); err != nil {
		t.Fatal(err)
	}
	if raw, err := peer.Next(ctx); err != nil || raw.Type != ceph.MgrOpenMessage || raw.Open != nil {
		t.Fatalf("MMgrOpen on the command path %+v %v", raw, err)
	}
	_ = peerMGR.Conn.SetDeadline(time.Now().Add(5 * time.Second))
	for {
		frame, err := peerMGR.R.Read()
		if err != nil {
			t.Fatal(err)
		}
		if frame.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(frame)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := command.CommandReply(m, 1<<20)
		if m.Type != ceph.TellCommandReplyMessage || m.Transaction != 12 || err != nil || decoded.Code != -13 || decoded.Message != "denied" || string(m.Data) != "out" {
			t.Fatalf("MCommandReply %+v %d %q %v", m, decoded.Code, decoded.Message, err)
		}
		break
	}
	// A dialer sees its refusal before the messenger records it, so read
	// all four refusal records before reading State.
	policyRefusals := 0
	for after, refused := uint64(0), 0; refused < 4; {
		r, err := n.WaitRefusal(ctx, after)
		if err != nil {
			t.Fatal("refusal records", refused, err)
		}
		after = r.Sequence
		if r.Refused {
			refused++
			if r.Stage == string(messenger.AcceptIdentification) && errors.Is(r.Err, messenger.ErrSessionPolicy) {
				policyRefusals++
			}
		}
	}
	if policyRefusals != 2 {
		t.Fatalf("got %d session policy refusals, want 2", policyRefusals)
	}
	if st := n.State(); st.CommandPeers != 1 || st.Clients != 0 || st.Peers != 0 || st.Refused < 4 {
		t.Fatalf("messenger state %+v", st)
	}
	// MarkDown does not touch the lossy command session.
	if n.MarkDown([]ceph.Address{{Type: 2, Endpoint: endpoint}}) {
		t.Fatal("MarkDown closed a command session")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 || seen[0].Entity != "mgr.x" || seen[0].MgrGlobalID != 3 || seen[0].Generation != 0 || seen[0].Remote != remote {
		t.Fatalf("authorized peers %+v", seen)
	}
}
