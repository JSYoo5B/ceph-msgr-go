package cephmsgr

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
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
func identityTestClient(t *testing.T, ctx context.Context, cephfs bool, idents chan<- clientIdent) *Client {
	t.Helper()
	options := mockOptions(t, 20, [16]byte{1})
	options.EnableMDS, options.EnableCephFS, options.EnableOSD = true, cephfs, true
	options.MaxMDSConnections, options.MaxOSDConnections = 4, 4
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		clientPipe, server := net.Pipe()
		var seen clientIdent
		seen.endpoint = endpoint
		addresses := func(a []msgr.Address) {
			if len(a) == 1 {
				seen.nonce = a[0].Nonce
			}
		}
		globalSeq := func(s uint64) { seen.globalSeq = s; idents <- seen }
		switch endpoint {
		case "192.0.2.1:6805":
			peer := &mdsTestPeer{conn: server, client: &mdsTestClientConn{Conn: clientPipe}, requests: make(chan msgr.MessageData, 8), done: make(chan struct{}), errors: make(chan error, 1), cephfs: cephfs}
			go func() {
				defer server.Close()
				r, _, err := mdsMockAuthenticate(server, peerConfig{role: 2, cephfs: cephfs, clientAddresses: addresses, clientGlobalSeq: globalSeq})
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
				r, _, err := mockAuthenticate(server, peerConfig{role: 4, id: id, clientAddresses: addresses, clientGlobalSeq: globalSeq})
				for err == nil {
					_, err = r.Read()
				}
			}()
		default:
			go mdsMockMonitorServices(server, 42, cephx.ServiceAuth|cephx.ServiceMgr|cephx.ServiceOSD|cephx.ServiceMDS)
		}
		return clientPipe, nil
	}
	c, err := Dial(ctx, options)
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
			osd0, err := c.OpenOSD(ctx, OSDTarget{ID: 0, Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.1:6804"))
			if _, err := c.OpenOSD(ctx, OSDTarget{ID: 1, Address: "192.0.2.2:6804"}); err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.2:6804"))
			if _, err := c.OpenMDS(ctx, MDSTarget{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"}); err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.1:6805"))
			// The MDS registers stateful client connections by this one
			// address: a second handle at the MDS address is refused.
			if _, err := c.OpenMDS(ctx, MDSTarget{FilesystemID: 8, Rank: 0, Address: "v2:192.0.2.1:6805/17"}); !errors.Is(err, ErrMDSAddressInUse) {
				t.Fatal("second handle at one MDS address", err)
			}
			if err := osd0.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := c.OpenOSD(ctx, OSDTarget{ID: 0, Address: "192.0.2.1:6804"}); err != nil {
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
			if _, err := other.OpenOSD(ctx, OSDTarget{ID: 0, Address: "192.0.2.1:6804"}); err != nil {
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
	first, err := c.OpenOSD(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	peer1 := <-peers
	refusedOn(first, peer1)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := c.OpenOSD(ctx, target)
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
	var unknown *OutcomeUnknownError
	if err := <-pending; !errors.As(err, &unknown) {
		t.Fatal("a sent request cut off by Close lost its unknown outcome", err)
	}
	if dials.Load() != 2 {
		t.Fatal("unexpected OSD dials", dials.Load())
	}
}
