package mds

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// clientIdent is one OSD or MDS ClientIdent a synthetic peer observed.
type clientIdent struct {
	endpoint  string
	addresses []ceph.Address
	nonce     uint32 // of the only address
	globalSeq uint64
}

// identityPeer is one connection's synthetic peer: the client address its
// HELLO reports, the default when nil, and the features of its SERVER_IDENT.
type identityPeer struct {
	hello    func(transport.Tag, []byte) []byte
	features uint64
}

// identityTestClient dials a client whose OSD (192.0.2.1:6804 as osd.0,
// 192.0.2.2:6804 as osd.1) and MDS (192.0.2.1:6805) peers report every
// ClientIdent on idents. Synthetic peers only: this checks what the client
// presents, not what a native daemon does with it.
func identityTestClient(t *testing.T, ctx context.Context, cephfs bool, idents chan<- clientIdent) *control.Client {
	t.Helper()
	return identityTestClientWith(t, ctx, cephfs, idents, func(string) identityPeer { return identityPeer{} })
}

// identityTestClientWith also lets a test script the peer of each dialed OSD
// or MDS endpoint.
func identityTestClientWith(t *testing.T, ctx context.Context, cephfs bool, idents chan<- clientIdent, script func(endpoint string) identityPeer) *control.Client {
	t.Helper()
	options := controltest.Options(t, 20, [16]byte{1})
	options.EnableMDS, options.EnableCephFS, options.EnableOSD = true, cephfs, true
	options.MaxMDSConnections, options.MaxOSDConnections = 4, 4
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		clientPipe, server := net.Pipe()
		var seen clientIdent
		seen.endpoint = endpoint
		observe := func(i peertest.Identity) {
			seen.addresses, seen.globalSeq = i.Addresses, i.GlobalSeq
			if len(i.Addresses) == 1 {
				seen.nonce = i.Addresses[0].Nonce
			}
			idents <- seen
		}
		switch endpoint {
		case "192.0.2.1:6805":
			scripted := script(endpoint)
			peer := &mdsTestPeer{conn: server, client: &mdsTestClientConn{Conn: clientPipe}, requests: make(chan message.Message, 8), done: make(chan struct{}), errors: make(chan error, 1), cephfs: cephfs}
			peertest.Run(t, server, func() error {
				defer cleanuptest.Close(server)
				r, _, err := clienttest.Authenticate(server, clienttest.Peer{Role: 2, CephFS: cephfs, ClientIdent: observe, Payload: scripted.hello, ServerFeatures: scripted.features})
				for err == nil {
					_, err = r.Read()
				}
				return err
			})
			return peer.client, nil
		case "192.0.2.1:6804", "192.0.2.2:6804":
			scripted := script(endpoint)
			id := uint64(0)
			if endpoint == "192.0.2.2:6804" {
				id = 1
			}
			peertest.Run(t, server, func() error {
				defer cleanuptest.Close(server)
				r, _, err := clienttest.Authenticate(server, clienttest.Peer{Role: 4, ID: id, ClientIdent: observe, Payload: scripted.hello, ServerFeatures: scripted.features})
				for err == nil {
					_, err = r.Read()
				}
				return err
			})
		default:
			peertest.Run(t, server, func() error {
				return mdsMockMonitorServices(server, 42, ceph.EntityTypeAuth|ceph.EntityTypeMgr|ceph.EntityTypeOSD|ceph.EntityTypeMDS)
			})
		}
		return clientPipe, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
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
			defer cleanuptest.Close(c)
			shared := c.Snapshot().AddressNonce
			if shared == 0 {
				t.Fatal("dialed client has no address nonce")
			}
			var seen []clientIdent
			osd0, err := osd.Open(ctx, c, osd.Target{ID: 0, Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.1:6804"))
			if _, err := osd.Open(ctx, c, osd.Target{ID: 1, Address: "192.0.2.2:6804"}); err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.2:6804"))
			if _, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"}); err != nil {
				t.Fatal(err)
			}
			seen = append(seen, nextClientIdent(t, ctx, idents, "192.0.2.1:6805"))
			// The MDS registers stateful client connections by this one
			// address: a second handle at the MDS address is refused.
			if _, err := Open(ctx, c, Target{FilesystemID: 8, Rank: 0, Address: "v2:192.0.2.1:6805/17"}); !errors.Is(err, ErrAddressInUse) {
				t.Fatal("second handle at one MDS address", err)
			}
			if err := osd0.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := osd.Open(ctx, c, osd.Target{ID: 0, Address: "192.0.2.1:6804"}); err != nil {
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
			defer cleanuptest.Close(other)
			if other.Snapshot().AddressNonce == 0 || other.Snapshot().AddressNonce == shared {
				t.Fatal("a new client did not sample its own nonce", other.Snapshot().AddressNonce, shared)
			}
			if _, err := osd.Open(ctx, other, osd.Target{ID: 0, Address: "192.0.2.1:6804"}); err != nil {
				t.Fatal(err)
			}
			if got := nextClientIdent(t, ctx, idents, "192.0.2.1:6804"); got.nonce != other.Snapshot().AddressNonce {
				t.Fatal("a new client's OSD connection did not present its own nonce", got.nonce)
			}
		})
	}
}

// TestClientGlobalSequenceIncreasesAcrossMDSResumesAndReopen checks that
// Messenger resumes take their global sequence from the client's one
// sequence, as fresh identifications do: a fresh MDS identification, two
// SESSION_RECONNECT resumes and a fresh handle opened again at the same MDS
// address present one address, although each peer reports another IP, and
// strictly increasing global sequences. With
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
				addresses []ceph.Address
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
				// The client's path changes with every connection.
				peer.payload = clienttest.HelloReporting(reportedAddress(fmt.Sprintf("198.51.100.%d", dial)))
				var addresses []ceph.Address
				peer.clientAddresses = func(a []ceph.Address) { addresses = a }
				peer.clientGlobalSeq = func(s uint64) { record(presented{dial: dial, addresses: addresses, globalSeq: s}) }
				if dial != 2 && dial != 3 {
					return
				}
				retried := false
				peer.reconnect = func(f transport.Frame) (transport.Tag, []byte) {
					d := wire.NewDecoder(f.Segments[0])
					addresses := codec.DecodeAddresses(d)
					d.U64()
					d.U64()
					globalSeq := d.U64()
					record(presented{dial: dial, resume: true, addresses: addresses, globalSeq: globalSeq})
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
			target := Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"}
			m, err := Open(ctx, c, target)
			if err != nil {
				t.Fatal(err)
			}
			first := <-peers
			pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
			first.next(t)
			first.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
			opened := <-pending
			if opened.err != nil {
				t.Fatal(opened.err)
			}
			// Every resumed path reports another source IP.
			waitResumes := func(n uint64) {
				t.Helper()
				defer func() { checkStateAddress(t, c, presentedAddress(c, "198.51.100.1")) }()
				for m.Resumes() < n {
					select {
					case <-ctx.Done():
						t.Fatal("MDS session did not resume", m.Resumes(), n)
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
			_ = first.conn.Close()
			second := <-peers
			waitResumes(1)
			_ = second.conn.Close()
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
				if msg.Type == ceph.ClientSessionMessage && wire.NewDecoder(msg.Front).U32() == cephmds.SessionRequestClose {
					break
				}
			}
			third.send(t, mdsSessionReply(cephmds.SessionClose, 0))
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(ctx, c, target); err != nil {
				t.Fatal("reopened MDS handle at the same address", err)
			}
			checkStateAddress(t, c, presentedAddress(c, "198.51.100.1"))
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
			shared := presentedAddress(c, "198.51.100.1")
			for i, got := range seen {
				if !slices.Equal(got.addresses, shared) {
					t.Fatalf("attempt %d (dial %d) presented %v, the client's address is %v", i, got.dial, got.addresses, shared)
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

// reportedAddress is a source address as a daemon's HELLO reports it, with the
// port of the connection.
func reportedAddress(ip string) ceph.Address {
	return ceph.Address{Type: 2, Endpoint: netip.AddrPortFrom(netip.MustParseAddr(ip), 47110)}
}

// presentedAddress is the CLIENT_IDENT address vector of c at ip.
func presentedAddress(c *control.Client, ip string) []ceph.Address {
	return []ceph.Address{{Type: 2, Nonce: c.Snapshot().AddressNonce, Endpoint: netip.AddrPortFrom(netip.MustParseAddr(ip), 0)}}
}

// checkStateAddress requires State.Address to be the one address that peers
// were presented.
func checkStateAddress(t *testing.T, c *control.Client, presented []ceph.Address) {
	t.Helper()
	if got := c.Snapshot().Address; !slices.Equal([]ceph.Address{got}, presented) {
		t.Fatalf("the state has address %+v, peers were presented %+v", got, presented)
	}
}

const (
	identityOSD0 = "192.0.2.1:6804"
	identityOSD1 = "192.0.2.2:6804"
	identityMDS  = "192.0.2.1:6805"
)

// openIdentityPeer opens the synthetic daemon at endpoint and returns its close.
func openIdentityPeer(ctx context.Context, c *control.Client, endpoint string) (func() error, error) {
	if endpoint == identityMDS {
		m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:" + identityMDS + "/17"})
		if err != nil {
			return nil, err
		}
		return m.Close, nil
	}
	id := int32(0)
	if endpoint == identityOSD1 {
		id = 1
	}
	o, err := osd.Open(ctx, c, osd.Target{ID: id, Address: endpoint})
	if err != nil {
		return nil, err
	}
	return o.Close, nil
}

// TestClientPresentsTheAddressItsFirstOSDOrMDSReports gives the client another
// source IP on every path, IPv6 included. The first OSD or MDS connection
// decides for all later ones, reopened ones too. The MON, which reports yet
// another IP (192.0.2.2), does not. State.Address is zero before that first
// connection and holds what every peer was presented from then on, also with
// every connection closed and after Close of the client.
func TestClientPresentsTheAddressItsFirstOSDOrMDSReports(t *testing.T) {
	reports := map[string]string{identityOSD0: "198.51.100.1", identityOSD1: "2001:db8::1", identityMDS: "203.0.113.1"}
	for name, order := range map[string][]string{
		"OSD first":      {identityOSD0, identityOSD1, identityMDS},
		"IPv6 OSD first": {identityOSD1, identityMDS, identityOSD0},
		"MDS first":      {identityMDS, identityOSD0, identityOSD1},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			idents := make(chan clientIdent, 16)
			c := identityTestClientWith(t, ctx, true, idents, func(endpoint string) identityPeer {
				return identityPeer{hello: clienttest.HelloReporting(reportedAddress(reports[endpoint]))}
			})
			defer cleanuptest.Close(c)
			if got := c.Snapshot().Address; got != (ceph.Address{}) {
				t.Fatal("the state has an address before the first OSD or MDS connection", got)
			}
			want, last := presentedAddress(c, reports[order[0]]), uint64(0)
			for round := range 2 {
				var closes []func() error
				for _, endpoint := range order {
					closePeer, err := openIdentityPeer(ctx, c, endpoint)
					if err != nil {
						t.Fatal(err)
					}
					closes = append(closes, closePeer)
					got := nextClientIdent(t, ctx, idents, endpoint)
					if !slices.Equal(got.addresses, want) || got.globalSeq <= last {
						t.Fatalf("round %d: %s got %v and global sequence %d, want %v above %d", round, endpoint, got.addresses, got.globalSeq, want, last)
					}
					last = got.globalSeq
					checkStateAddress(t, c, want)
				}
				for _, closePeer := range closes {
					if err := closePeer(); err != nil {
						t.Fatal(err)
					}
				}
				checkStateAddress(t, c, want)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			checkStateAddress(t, c, want)
		})
	}
}

// TestConcurrentFirstConnectionsPresentOneAddress holds the HELLO of both
// first connections until both are under way, so each learns its own IP before
// either identifies. One of the two must win for both. Snapshots taken
// meanwhile have no address or the winner, never the loser.
func TestConcurrentFirstConnectionsPresentOneAddress(t *testing.T) {
	reports := map[string]string{identityOSD0: "198.51.100.1", identityOSD1: "198.51.100.2", identityMDS: "198.51.100.3"}
	for _, pair := range [][2]string{{identityOSD0, identityOSD1}, {identityOSD0, identityMDS}} {
		t.Run(pair[1], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			idents := make(chan clientIdent, 16)
			var both sync.WaitGroup
			both.Add(2)
			c := identityTestClientWith(t, ctx, true, idents, func(endpoint string) identityPeer {
				report := clienttest.HelloReporting(reportedAddress(reports[endpoint]))
				return identityPeer{hello: func(tag transport.Tag, p []byte) []byte {
					if tag == transport.Hello && slices.Contains(pair[:], endpoint) {
						both.Done()
						both.Wait()
					}
					return report(tag, p)
				}}
			})
			defer cleanuptest.Close(c)
			observed, stop := make(chan []ceph.Address), make(chan struct{})
			go func() {
				var changes []ceph.Address
				for {
					if got := c.Snapshot().Address; len(changes) == 0 || changes[len(changes)-1] != got {
						changes = append(changes, got)
					}
					select {
					case <-stop:
						observed <- changes
						return
					default:
						runtime.Gosched()
					}
				}
			}()
			opened := make(chan error, 2)
			for _, endpoint := range pair {
				go func() { _, err := openIdentityPeer(ctx, c, endpoint); opened <- err }()
			}
			var failed error
			for range pair {
				failed = errors.Join(failed, <-opened)
			}
			close(stop)
			changes := <-observed
			if failed != nil {
				t.Fatal(failed)
			}
			a, b := <-idents, <-idents
			if a.endpoint == b.endpoint || a.globalSeq == b.globalSeq || !slices.Equal(a.addresses, b.addresses) ||
				!slices.Equal(a.addresses, presentedAddress(c, reports[pair[0]])) && !slices.Equal(a.addresses, presentedAddress(c, reports[pair[1]])) {
				t.Fatalf("concurrent first connections presented %+v and %+v", a, b)
			}
			checkStateAddress(t, c, a.addresses)
			for i, got := range changes {
				if got != a.addresses[0] && (i > 0 || got != (ceph.Address{})) {
					t.Fatalf("snapshots during setup had the addresses %+v, the client's is %+v", changes, a.addresses)
				}
			}
			// A daemon the client has not used yet.
			next := identityOSD1
			if pair[1] == identityOSD1 {
				next = identityMDS
			}
			if _, err := openIdentityPeer(ctx, c, next); err != nil {
				t.Fatal(err)
			}
			if got := nextClientIdent(t, ctx, idents, next); !slices.Equal(got.addresses, a.addresses) || got.globalSeq <= max(a.globalSeq, b.globalSeq) {
				t.Fatalf("later connection presented %+v after %+v and %+v", got, a, b)
			}
		})
	}
}

// TestClientAddressAfterAFailedFirstConnection checks what a first attempt
// that fails leaves behind. Once it presented an address, the client keeps
// that one. A HELLO without an IP ends the attempt before CLIENT_IDENT and
// selects nothing, and no longer matters once there is an address.
func TestClientAddressAfterAFailedFirstConnection(t *testing.T) {
	for _, tc := range []struct {
		name      string
		first     ceph.Address
		features  uint64
		presented bool
		want      string
	}{
		{"refused features", reportedAddress("198.51.100.1"), 1, true, "198.51.100.1"},
		{"no address", ceph.Address{}, 0, false, "198.51.100.2"},
		{"unspecified address", reportedAddress("0.0.0.0"), 0, false, "198.51.100.2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			idents := make(chan clientIdent, 16)
			var refuse sync.Once
			c := identityTestClientWith(t, ctx, true, idents, func(endpoint string) identityPeer {
				if endpoint == identityOSD1 {
					return identityPeer{hello: clienttest.HelloReporting(reportedAddress("198.51.100.2"))}
				}
				peer := identityPeer{hello: clienttest.HelloReporting(tc.first)}
				refuse.Do(func() { peer.features = tc.features })
				return peer
			})
			defer cleanuptest.Close(c)
			if _, err := openIdentityPeer(ctx, c, identityOSD0); err == nil || tc.presented != errors.Is(err, ceph.ErrFeatures) {
				t.Fatal("first connection", err)
			}
			want := presentedAddress(c, tc.want)
			if tc.presented {
				if got := nextClientIdent(t, ctx, idents, identityOSD0); !slices.Equal(got.addresses, want) {
					t.Fatal("first connection presented", got.addresses)
				}
				checkStateAddress(t, c, want)
			} else if got := c.Snapshot().Address; got != (ceph.Address{}) {
				t.Fatal("a report without an IP gave the state an address", got)
			}
			for _, endpoint := range []string{identityOSD1, identityOSD0} {
				if _, err := openIdentityPeer(ctx, c, endpoint); err != nil {
					t.Fatal(endpoint, err)
				}
				if got := nextClientIdent(t, ctx, idents, endpoint); !slices.Equal(got.addresses, want) {
					t.Fatalf("%s got %v, want %v", endpoint, got.addresses, want)
				}
				checkStateAddress(t, c, want)
			}
		})
	}
}

// TestStandbyCommandSelectsTheClientAddress sends a standby command first,
// which opens no metadata session. The ranked connection after it presents
// the address that the standby's HELLO reported.
func TestStandbyCommandSelectsTheClientAddress(t *testing.T) {
	presented := make(chan []ceph.Address, 2)
	c, peers, ctx := cephfsTestClientWith(t, func(p *mdsTestPeer, dial int) {
		p.payload = clienttest.HelloReporting(reportedAddress(fmt.Sprintf("198.51.100.%d", dial)))
		p.clientAddresses = func(a []ceph.Address) { presented <- a }
		if dial == 1 {
			p.cephfs, p.rank = false, math.MaxUint64
		}
	})
	u, target := standbySnapshot()
	done := make(chan error, 1)
	go func() {
		_, err := u.StandbyCommand(ctx, c, target, ceph.Command{JSON: []byte(`{"prefix":"raw"}`)})
		done <- err
	}()
	peer := <-peers
	peer.reply(t, peer.next(t), 0, "", nil)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, c, Target{Address: "v2:192.0.2.1:6805/17"}); err != nil {
		t.Fatal(err)
	}
	want := presentedAddress(c, "198.51.100.1")
	checkStateAddress(t, c, want)
	for i, got := range [][]ceph.Address{<-presented, <-presented} {
		if !slices.Equal(got, want) {
			t.Fatalf("connection %d presented %v, want %v", i, got, want)
		}
	}
}
