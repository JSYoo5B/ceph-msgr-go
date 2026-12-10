package cephmsgr

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// clientIdent is one OSD or MDS ClientIdent a synthetic peer observed.
type clientIdent struct {
	endpoint  string
	nonce     uint32
	globalSeq uint64
}

// identityTestClient dials a client whose OSD (192.0.2.1:6804 as osd.0,
// 192.0.2.2:6804 as osd.1) and MDS (192.0.2.1:6805) peers report every
// ClientIdent on idents. Synthetic peers only: this checks what the client
// presents, not what a native daemon does with it.
func identityTestClient(t *testing.T, ctx context.Context, cephfs bool, idents chan<- clientIdent) *control.Client {
	t.Helper()
	options := controltest.Options(t, 20, [16]byte{1})
	options.EnableMDS, options.EnableCephFS, options.EnableOSD = true, cephfs, true
	options.MaxMDSConnections, options.MaxOSDConnections = 4, 4
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		clientPipe, server := net.Pipe()
		var seen clientIdent
		seen.endpoint = endpoint
		addresses := func(a []ceph.Address) {
			if len(a) == 1 {
				seen.nonce = a[0].Nonce
			}
		}
		globalSeq := func(s uint64) { seen.globalSeq = s; idents <- seen }
		switch endpoint {
		case "192.0.2.1:6805":
			peer := &mdsTestPeer{conn: server, client: &mdsTestClientConn{Conn: clientPipe}, requests: make(chan message.Message, 8), done: make(chan struct{}), errors: make(chan error, 1), cephfs: cephfs}
			go func() {
				defer server.Close()
				r, _, err := mdsMockAuthenticate(server, clienttest.Peer{Role: 2, CephFS: cephfs, ClientAddresses: addresses, ClientGlobalSeq: globalSeq})
				for err == nil {
					_, err = r.Read()
				}
			}()
			return peer.client, nil
		case "192.0.2.1:6804", "192.0.2.2:6804":
			id := uint64(0)
			if endpoint == "192.0.2.2:6804" {
				id = 1
			}
			go func() {
				defer server.Close()
				r, _, err := clienttest.Authenticate(server, clienttest.Peer{Role: 4, ID: id, ClientAddresses: addresses, ClientGlobalSeq: globalSeq})
				for err == nil {
					_, err = r.Read()
				}
			}()
		default:
			go mdsMockMonitorServices(server, 42, ceph.EntityTypeAuth|ceph.EntityTypeMgr|ceph.EntityTypeOSD|ceph.EntityTypeMDS)
		}
		return clientPipe, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func nextClientIdent(t *testing.T, ctx context.Context, idents <-chan clientIdent, endpoint string) clientIdent {
	t.Helper()
	select {
	case got := <-idents:
		if got.endpoint != endpoint {
			t.Fatalf("ClientIdent from %s, want %s", got.endpoint, endpoint)
		}
		return got
	case <-ctx.Done():
		t.Fatal("no ClientIdent from", endpoint)
	}
	return clientIdent{}
}

// TestClientSharesOneAddressNonceForEveryOSDAndMDSConnection checks the
// client identity contract with and without the CephFS profile: every OSD and
// MDS connection, an OSD handle opened again after Close included, presents
// State.AddressNonce, and each fresh identification takes a global sequence
// above the previous one, as one native Messenger's connections do. A second
// client has its own nonce.
func TestClientSharesOneAddressNonceForEveryOSDAndMDSConnection(t *testing.T) {
	for _, cephfs := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "cephfs"}[cephfs], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			idents := make(chan clientIdent, 16)
			c := identityTestClient(t, ctx, cephfs, idents)
			shared := c.Snapshot().AddressNonce
			if shared == 0 {
				t.Fatal("dialed client has no address nonce")
			}
			var seen []clientIdent
			osd0, err := OpenOSD(ctx, c, OSDTarget{ID: 0, Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.1:6804"))
			if _, err := OpenOSD(ctx, c, OSDTarget{ID: 1, Address: "192.0.2.2:6804"}); err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.2:6804"))
			if _, err := OpenMDS(ctx, c, MDSTarget{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"}); err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.1:6805"))
			// The MDS registers stateful client connections by this one
			// address: a second handle at the MDS address is refused.
			if _, err := OpenMDS(ctx, c, MDSTarget{FilesystemID: 8, Rank: 0, Address: "v2:192.0.2.1:6805/17"}); !errors.Is(err, ErrMDSAddressInUse) {
				t.Fatal("second handle at one MDS address", err)
			}
			if err := osd0.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenOSD(ctx, c, OSDTarget{ID: 0, Address: "192.0.2.1:6804"}); err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.1:6804"))
			for i, got := range seen {
				if got.nonce != shared {
					t.Fatalf("connection %d to %s presented nonce %d, the client's is %d", i, got.endpoint, got.nonce, shared)
				}
				if i > 0 && got.globalSeq <= seen[i-1].globalSeq {
					t.Fatalf("connection %d to %s took global sequence %d after %d", i, got.endpoint, got.globalSeq, seen[i-1].globalSeq)
				}
			}
			if c.Snapshot().AddressNonce != shared {
				t.Fatal("address nonce changed within the client")
			}
			other := identityTestClient(t, ctx, cephfs, idents)
			if other.Snapshot().AddressNonce == 0 || other.Snapshot().AddressNonce == shared {
				t.Fatal("a new client did not sample its own nonce", other.Snapshot().AddressNonce, shared)
			}
			if _, err := OpenOSD(ctx, other, OSDTarget{ID: 0, Address: "192.0.2.1:6804"}); err != nil {
				t.Fatal(err)
			}
			if got := nextClientIdent(t, ctx, idents, "192.0.2.1:6804"); got.nonce != other.Snapshot().AddressNonce {
				t.Fatal("a new client's OSD connection did not present its own nonce", got.nonce)
			}
		})
	}
}

// TestFencedClientStaysFencedAcrossOSDReopen checks what a fenced client
// reports. The synthetic OSD answers OSDBlocklisted, as the pinned
// PrimaryLogPG::do_op answers a request whose source address the map
// blocklists. The client returns that known refusal with the raw reply and
// sends nothing again; a handle opened after Close presents the same address,
// so its request is refused the same way. A request sent and then cut off by
// Close keeps its unknown outcome.
func TestFencedClientStaysFencedAcrossOSDReopen(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target := OSDTarget{ID: 0, Address: "192.0.2.1:6804"}
	refusedOn := func(o *OSDConnection, peer *osdTestPeer) OSDReply {
		t.Helper()
		type outcome struct {
			reply OSDReply
			err   error
		}
		done := make(chan outcome, 1)
		go func() { r, err := o.Request(ctx, osdTestRequest()); done <- outcome{r, err} }()
		request := peer.next(t)
		peer.replyCode(t, request, OSDBlocklisted)
		got := <-done
		var osdErr *OSDError
		if !errors.As(got.err, &osdErr) || osdErr.Code != OSDBlocklisted || got.reply.Code != OSDBlocklisted || got.reply.Transaction != request.Transaction || len(got.reply.RawFront) == 0 {
			t.Fatalf("blocklisted refusal not returned as a known result: %+v %v", got.reply, got.err)
		}
		select {
		case again := <-peer.requests:
			t.Fatal("refused request sent again", again.Transaction)
		case <-time.After(100 * time.Millisecond):
		}
		return got.reply
	}
	first, err := OpenOSD(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	peer1 := <-peers
	refusedOn(first, peer1)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := OpenOSD(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	peer2 := <-peers
	refusedOn(second, peer2)
	if peer1.nonce == 0 || peer2.nonce != peer1.nonce || peer2.nonce != c.Snapshot().AddressNonce || peer2.globalSeq <= peer1.globalSeq {
		t.Fatalf("reopened OSD connection changed the fenced identity: nonce %d then %d (client %d), global sequence %d then %d",
			peer1.nonce, peer2.nonce, c.Snapshot().AddressNonce, peer1.globalSeq, peer2.globalSeq)
	}
	pending := make(chan error, 1)
	go func() { _, err := second.Request(ctx, osdTestRequest()); pending <- err }()
	peer2.next(t)
	second.Close()
	var unknown *messenger.OutcomeUnknownError
	if err := <-pending; !errors.As(err, &unknown) {
		t.Fatal("a sent request cut off by Close lost its unknown outcome", err)
	}
	if dials.Load() != 2 {
		t.Fatal("unexpected OSD dials", dials.Load())
	}
}

// TestClientGlobalSequenceIncreasesAcrossMDSResumesAndReopen checks that
// Messenger resumes take their global sequence from the client's one
// sequence, as fresh identifications do: a fresh MDS identification, two
// SESSION_RECONNECT resumes and a fresh handle opened again at the same MDS
// address present one nonce and strictly increasing global sequences. With
// retry, the peer answers the second resume's first attempt with
// SESSION_RETRY_GLOBAL; the client continues above the peer's value and so
// does the reopened handle (pinned ProtocolV2::handle_session_retry_global
// and AsyncMessenger::get_global_seq). A daemon that still holds the earlier
// connection drops a new one with a lower global sequence as stale
// (ProtocolV2::handle_existing_connection). Synthetic peers only.
func TestClientGlobalSequenceIncreasesAcrossMDSResumesAndReopen(t *testing.T) {
	for _, retryGlobal := range []bool{false, true} {
		t.Run(map[bool]string{false: "resumes", true: "retry global"}[retryGlobal], func(t *testing.T) {
			type presented struct {
				dial      int
				resume    bool
				nonce     uint32
				globalSeq uint64
			}
			var mu sync.Mutex
			var seen []presented
			var retryValue uint64
			record := func(p presented) {
				mu.Lock()
				defer mu.Unlock()
				seen = append(seen, p)
			}
			c, peers, ctx := cephfsTestClientWith(t, func(peer *mdsTestPeer, dial int) {
				var nonce uint32
				peer.clientAddresses = func(a []ceph.Address) {
					if len(a) == 1 {
						nonce = a[0].Nonce
					}
				}
				peer.clientGlobalSeq = func(s uint64) { record(presented{dial: dial, nonce: nonce, globalSeq: s}) }
				if dial != 2 && dial != 3 {
					return
				}
				retried := false
				peer.reconnect = func(f transport.Frame) (transport.Tag, []byte) {
					d := wire.NewDecoder(f.Segments[0])
					addresses := ceph.DecodeAddresses(d)
					d.U64()
					d.U64()
					globalSeq := d.U64()
					p := presented{dial: dial, resume: true, globalSeq: globalSeq}
					if len(addresses) == 1 {
						p.nonce = addresses[0].Nonce
					}
					record(p)
					e := wire.Encoder{}
					if retryGlobal && dial == 3 && !retried {
						// The MDS holds a connection of this client with a
						// higher global sequence.
						retried = true
						mu.Lock()
						retryValue = globalSeq + 1000
						e.U64(retryValue)
						mu.Unlock()
						return transport.SessionRetryGlobal, e.Data
					}
					e.U64(0)
					return transport.SessionReconnectOK, e.Data
				}
			})
			target := MDSTarget{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"}
			m, err := OpenMDS(ctx, c, target)
			if err != nil {
				t.Fatal(err)
			}
			first := <-peers
			pending := mdsStartSession(m, ctx, MDSSessionOptions{RenewInterval: time.Hour})
			first.next(t)
			first.send(t, mdsSessionV7(mds.SessionOpen, 0, nil, 0, false))
			opened := <-pending
			if opened.err != nil {
				t.Fatal(opened.err)
			}
			waitResumes := func(n uint64) {
				t.Helper()
				for m.Resumes() < n {
					select {
					case <-ctx.Done():
						t.Fatal("MDS session did not resume", m.Resumes(), n)
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
			first.conn.Close()
			second := <-peers
			waitResumes(1)
			second.conn.Close()
			third := <-peers
			waitResumes(2)
			// Close the CephFS session on the resumed transport, so the
			// address is free for a fresh handle. The resumed MDS continues
			// its own message stream; retransmitted messages precede the
			// close request.
			third.seq = first.seq
			closed := make(chan error, 1)
			go func() { closed <- opened.session.Close(ctx) }()
			for {
				msg := third.next(t)
				if msg.Type == ceph.ClientSessionMessage && wire.NewDecoder(msg.Front).U32() == mds.SessionRequestClose {
					break
				}
			}
			third.send(t, mdsSessionReply(mds.SessionClose, 0))
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenMDS(ctx, c, target); err != nil {
				t.Fatal("reopened MDS handle at the same address", err)
			}
			<-peers
			mu.Lock()
			defer mu.Unlock()
			wantResumes := 2
			if retryGlobal {
				wantResumes = 3
			}
			if len(seen) != 2+wantResumes || seen[0].dial != 1 || seen[0].resume || seen[len(seen)-1].dial != 4 || seen[len(seen)-1].resume {
				t.Fatalf("identifications presented: %+v", seen)
			}
			shared := c.Snapshot().AddressNonce
			for i, got := range seen {
				if got.nonce != shared {
					t.Fatalf("attempt %d (dial %d) presented nonce %d, the client's is %d", i, got.dial, got.nonce, shared)
				}
				if i > 0 && got.globalSeq <= seen[i-1].globalSeq {
					t.Fatalf("attempt %d (dial %d) took global sequence %d after %d: %+v", i, got.dial, got.globalSeq, seen[i-1].globalSeq, seen)
				}
			}
			if retryGlobal && seen[len(seen)-2].globalSeq <= retryValue {
				t.Fatalf("resume after RETRY_GLOBAL %d took global sequence %d", retryValue, seen[len(seen)-2].globalSeq)
			}
		})
	}
}
