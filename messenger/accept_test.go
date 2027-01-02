package messenger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic checks of the accepting handshake against this repository's
// own initiating code, used as an OSD-typed peer. They establish the frame
// order, refusals and identity binding of Accept.
// TestCephMgrAcceptorIntegration covers interoperability with a stock daemon.

type acceptFixture struct {
	messengertest.ServiceTicket
	t       *testing.T
	address ceph.Address
	policy  AcceptPolicy
	seq     uint64
	mu      sync.Mutex
	offers  []Compression
}

func newAcceptFixture(t *testing.T, kind uint16, mode ConnectionMode) *acceptFixture {
	f := &acceptFixture{ServiceTicket: messengertest.NewServiceTicket(t, kind), t: t}
	f.address = ceph.Address{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.10:6800")}
	f.policy = AcceptPolicy{
		Self: 0x10, ServerID: 9001, Addresses: []ceph.Address{f.address}, Peers: map[uint8]AcceptPeerFeatures{4: {testMgrOSDFeatures, testMgrOSDRequiredFeatures}}, Mode: mode,
		Verifier: serviceVerifier(ceph.EntityTypeMgr, f.Lookup), CheckIdentity: bindTicket, HandshakeLimit: 64 << 10, MessageLimit: 1 << 20,
		GlobalSeq: func() uint64 { f.mu.Lock(); defer f.mu.Unlock(); f.seq++; return f.seq },
		Authorize: func(context.Context, AcceptedPeer) error { return nil },
	}
	return f
}

// The MGR acceptor's masks toward an OSD peer (internal/policy
// testMgrOSDFeatures and testMgrOSDRequiredFeatures): SERVER_LUMINOUS
// (21) is required.
const (
	testMgrOSDFeatures         = testFeatures | 1<<0 | 1<<9 | 1<<13 | 1<<21
	testMgrOSDRequiredFeatures = 1<<21 | RequiredFeatures
)

type osdIdent struct {
	addresses             []ceph.Address
	target                *ceph.Address
	id                    uint64
	supported, required   uint64
	reconnectFirst, empty bool
}

// osdPeer authenticates as an OSD with this repository's initiating code,
// then sends a CLIENT_IDENT shaped like a stock OSD's MgrClient one.
func (f *acceptFixture) osdPeer(conn net.Conn, mode ConnectionMode, ident osdIdent) (*authenticatedChannel, transport.Frame, error) {
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	stage := ""
	channel, err := authenticateChannel(conn, &stage, channelConfig{target: f.address, peer: 0x10, auth: cephxAuth{f.Authorizer()}, mode: mode, limit: 1 << 20, self: f.Entity(), methods: f.offers})
	if err != nil {
		return nil, transport.Frame{}, err
	}
	if ident.reconnectFirst {
		e := wire.Encoder{}
		codec.EncodeAddresses(&e, []ceph.Address{{Type: 2, Nonce: 5, Endpoint: netip.MustParseAddrPort("192.0.2.20:6801")}})
		for range 5 {
			e.U64(1)
		}
		if err := channel.write(transport.SessionReconnect, e.Data); err != nil {
			return nil, transport.Frame{}, err
		}
		reset, err := channel.r.Read()
		if err != nil || reset.Tag != transport.SessionReset || !bytes.Equal(reset.Segments[0], []byte{1}) {
			return nil, transport.Frame{}, fmt.Errorf("session reset: %v %v", reset.Tag, err)
		}
	}
	if ident.addresses == nil && !ident.empty {
		ident.addresses = []ceph.Address{{Type: 2, Nonce: 5, Endpoint: netip.MustParseAddrPort("192.0.2.20:6801")}}
	}
	target := f.address
	if ident.target != nil {
		target = *ident.target
	}
	if ident.supported == 0 {
		ident.supported = ^uint64(0)
	}
	if ident.required == 0 {
		ident.required = 1<<0 | 1<<9 | 1<<13 | RequiredFeatures
	}
	e := wire.Encoder{}
	codec.EncodeAddresses(&e, ident.addresses)
	codec.EncodeAddress(&e, target)
	e.U64(ident.id)
	e.U64(11)
	e.U64(ident.supported)
	e.U64(ident.required)
	e.U64(sessionFlagLossy)
	e.U64(0)
	if err := channel.write(transport.ClientIdent, e.Data); err != nil {
		return nil, transport.Frame{}, err
	}
	reply, err := channel.r.Read()
	return channel, reply, err
}

type acceptResult struct {
	transport *Transport
	peer      AcceptedPeer
	err       error
}

func (f *acceptFixture) accept(server net.Conn) chan acceptResult {
	done := make(chan acceptResult, 1)
	go func() {
		policy := f.policy
		policy.Timeout = 3 * time.Second
		transport, peer, err := Accept(context.Background(), server, policy)
		done <- acceptResult{transport, peer, err}
	}()
	return done
}

func TestAcceptAdmitsAnOSDPeerInEachModeAndKeyType(t *testing.T) {
	for _, kind := range []uint16{cephx.AES, cephx.AES256K} {
		for _, mode := range []ConnectionMode{CRCMode, SecureMode} {
			f := newAcceptFixture(t, kind, mode)
			client, server := messengertest.TCPPair(t)
			done := f.accept(server)
			channel, reply, err := f.osdPeer(client, mode, osdIdent{id: 3, supported: testMgrOSDFeatures | 1<<40})
			if err != nil || reply.Tag != transport.ServerIdent {
				t.Fatalf("%d/%d: server ident %v %v", kind, mode, reply.Tag, err)
			}
			result := peertest.Receive(t, done)
			if result.err != nil {
				t.Fatal(result.err)
			}
			d := wire.NewDecoder(reply.Segments[0])
			addresses := codec.DecodeAddresses(d)
			gid, gseq, supported, required, flags, cookie := d.U64(), d.U64(), d.U64(), d.U64(), d.U64(), d.U64()
			if d.Done() != nil || len(addresses) != 1 || addresses[0] != f.address || gid != 9001 || gseq != 1 ||
				supported != testMgrOSDFeatures || required != 0x0800000000200000 || flags != 1 || cookie != 0 {
				t.Fatalf("server ident %v %d %d %#x %#x %d %d", addresses, gid, gseq, supported, required, flags, cookie)
			}
			p := result.peer
			if p.PeerType != 4 || ticketOf(p.Auth).EntityID != "3" || ticketOf(p.Auth).GlobalID != 4242 || ticketOf(p.Auth).SecretID != 7 ||
				p.PeerID != 3 || p.PeerGlobalSeq != 11 || p.ServerGlobalSeq != 1 || p.Features != testMgrOSDFeatures ||
				p.Mode != mode || p.Target != f.address || result.transport.GlobalID != 4242 || result.transport.Features != testMgrOSDFeatures {
				t.Fatalf("accepted peer %+v", p)
			}
			if channel.globalID != 4242 {
				t.Fatal("AUTH_DONE global ID", channel.globalID)
			}
			// Both directions carry messages on the published transport.
			m := message.Message{Sequence: 1, Type: 0x700, Version: 3, CompatVersion: 1, Front: []byte("open")}
			if err := channel.w.Write(transport.MessageFrame(m)); err != nil {
				t.Fatal(err)
			}
			got, err := result.transport.reader.Read()
			if err != nil {
				t.Fatal(err)
			}
			if decoded, err := transport.DecodeMessage(got); err != nil || string(decoded.Front) != "open" {
				t.Fatal("inbound message", err)
			}
			if err := result.transport.writer.Write(transport.MessageFrame(message.Message{Sequence: 1, Type: 0x701, Version: 1, CompatVersion: 1})); err != nil {
				t.Fatal(err)
			}
			if back, err := channel.r.Read(); err != nil || back.Tag != transport.Message {
				t.Fatal("outbound message", err)
			}
			_ = client.Close()
			_ = result.transport.Conn.Close()
		}
	}
}

func acceptRefusal(t *testing.T, result acceptResult, stage AcceptStage, refused bool, cause error) {
	t.Helper()
	if result.transport != nil {
		_ = result.transport.Conn.Close()
		t.Fatal("refused peer was published")
	}
	var accept *AcceptError
	if !errors.As(result.err, &accept) || accept.Stage != stage || accept.Refused != refused || (cause != nil && !errors.Is(result.err, cause)) {
		t.Fatalf("accept error %v, want stage %s refused %v cause %v", result.err, stage, refused, cause)
	}
}

func TestAcceptRefusesModesAndAuthorizersWithBadMethod(t *testing.T) {
	// The peer offers only CRC; the acceptor allows only secure.
	f := newAcceptFixture(t, cephx.AES256K, SecureMode)
	client, server := messengertest.TCPPair(t)
	done := f.accept(server)
	_, _, err := f.osdPeer(client, CRCMode, osdIdent{id: 3})
	var rejection *ceph.AuthenticationError
	if !errors.As(err, &rejection) || rejection.Code != -95 || rejection.Method != 2 {
		t.Fatal("mode refusal seen by the peer", err)
	}
	if !slices.Equal(rejection.AllowedMethods, []uint32{ceph.AuthMethodCephX}) || !slices.Equal(rejection.AllowedModes, []uint32{uint32(SecureMode)}) {
		t.Fatal("lost peer method or mode list")
	}
	_ = client.Close()
	acceptRefusal(t, peertest.Receive(t, done), AcceptAuthentication, true, ErrModeRefused)

	// Unknown secret ID, foreign service key and a wrong ticket key all end
	// with AUTH_BAD_METHOD -EACCES and the verifier's reason.
	for name, setup := range map[string]func(*acceptFixture){
		"unknown secret": func(f *acceptFixture) {
			f.SecretID = 8
			f.policy.Verifier = serviceVerifier(ceph.EntityTypeMgr, func(id uint64) (cephx.Key, bool) { return f.Service, id == 7 })
		},
		"wrong key": func(f *acceptFixture) {
			wrong := messengertest.Key(t, f.Kind, 0x99)
			f.policy.Verifier = serviceVerifier(ceph.EntityTypeMgr, func(uint64) (cephx.Key, bool) { return wrong, true })
		},
	} {
		f := newAcceptFixture(t, cephx.AES256K, SecureMode)
		setup(f)
		client, server := messengertest.TCPPair(t)
		done := f.accept(server)
		_, _, err := f.osdPeer(client, SecureMode, osdIdent{id: 3})
		if !errors.As(err, &rejection) || rejection.Code != -13 {
			t.Fatal(name, "peer saw", err)
		}
		_ = client.Close()
		result := peertest.Receive(t, done)
		var refusal *cephx.AuthorizerError
		if !errors.As(result.err, &refusal) {
			t.Fatal(name, result.err)
		}
		acceptRefusal(t, result, AcceptAuthentication, true, nil)
	}
}

func TestAcceptRejectsExhaustedGlobalSequence(t *testing.T) {
	f := newAcceptFixture(t, cephx.AES, CRCMode)
	f.policy.GlobalSeq = func() uint64 { return 0 }
	client, server := messengertest.TCPPair(t)
	defer func() { _ = client.Close() }()
	done := f.accept(server)
	if _, reply, err := f.osdPeer(client, CRCMode, osdIdent{id: 3}); err == nil {
		t.Fatalf("got frame %d after sequence exhaustion", reply.Tag)
	}
	acceptRefusal(t, peertest.Receive(t, done), AcceptIdentification, false, errGlobalSeqExhausted)
}

func TestAcceptBindsIdentityTargetAndFeatures(t *testing.T) {
	other := ceph.Address{Type: 2, Nonce: 78, Endpoint: netip.MustParseAddrPort("192.0.2.10:6800")}
	for _, c := range []struct {
		name    string
		ident   osdIdent
		osdID   string
		stage   AcceptStage
		refused bool
		cause   error
		frame   transport.Tag
	}{
		{"other OSD ID", osdIdent{id: 4}, "3", AcceptIdentification, true, ErrPeerIdentity, 0},
		{"non-decimal ticket ID", osdIdent{id: 3}, "03", AcceptIdentification, true, ErrPeerIdentity, 0},
		{"target nonce", osdIdent{id: 3, target: &other}, "3", AcceptIdentification, true, ErrPeerIdentity, 0},
		{"no address", osdIdent{id: 3, empty: true}, "3", AcceptIdentification, false, message.ErrFrame, 0},
		{"blank address", osdIdent{id: 3, addresses: []ceph.Address{{}}}, "3", AcceptIdentification, false, message.ErrFrame, 0},
		{"lacks SERVER_LUMINOUS", osdIdent{id: 3, supported: ^uint64(1 << 21)}, "3", AcceptIdentification, true, ceph.ErrFeatures, transport.IdentMissingFeatures},
		{"lacks MSG_ADDR2", osdIdent{id: 3, supported: ^uint64(1 << 59)}, "3", AcceptIdentification, true, ceph.ErrFeatures, transport.IdentMissingFeatures},
		{"requires CRUSH_MSR", osdIdent{id: 3, required: RequiredFeatures | 1<<38}, "3", AcceptIdentification, true, ceph.ErrFeatures, 0},
	} {
		f := newAcceptFixture(t, cephx.AES, CRCMode)
		f.EntityID = c.osdID
		client, server := messengertest.TCPPair(t)
		done := f.accept(server)
		_, reply, err := f.osdPeer(client, CRCMode, c.ident)
		if c.frame != 0 {
			if err != nil || reply.Tag != c.frame {
				t.Fatalf("%s: reply %v %v", c.name, reply.Tag, err)
			}
			want := uint64(1 << 21)
			if strings.Contains(c.name, "ADDR2") {
				want = 1 << 59
			}
			if got := wire.NewDecoder(reply.Segments[0]).U64(); got != want {
				t.Fatalf("%s: missing mask %#x", c.name, got)
			}
		} else if err == nil {
			t.Fatalf("%s: got frame %d instead of a close", c.name, reply.Tag)
		}
		_ = client.Close()
		acceptRefusal(t, peertest.Receive(t, done), c.stage, c.refused, c.cause)
		if f.seq != 0 {
			t.Fatalf("%s consumed a global sequence", c.name)
		}
	}
}

func TestAcceptAnswersReconnectWithResetAndRunsAuthorizationLast(t *testing.T) {
	f := newAcceptFixture(t, cephx.AES256K, SecureMode)
	var seen AcceptedPeer
	f.policy.Authorize = func(_ context.Context, p AcceptedPeer) error { seen = p; return nil }
	client, server := messengertest.TCPPair(t)
	done := f.accept(server)
	if _, reply, err := f.osdPeer(client, SecureMode, osdIdent{id: 3, reconnectFirst: true}); err != nil || reply.Tag != transport.ServerIdent {
		t.Fatal("after reset", reply.Tag, err)
	}
	result := peertest.Receive(t, done)
	if result.err != nil || seen.PeerID != 3 || ticketOf(seen.Auth).EntityID != "3" || seen.ServerGlobalSeq != 0 {
		t.Fatal("authorization input", seen, result.err)
	}
	_ = result.transport.Conn.Close()
	_ = client.Close()

	denied := errors.New("not this OSD")
	f.policy.Authorize = func(context.Context, AcceptedPeer) error { return denied }
	client, server = messengertest.TCPPair(t)
	done = f.accept(server)
	if _, _, err := f.osdPeer(client, SecureMode, osdIdent{id: 3}); err == nil {
		t.Fatal("denied peer got SERVER_IDENT")
	}
	_ = client.Close()
	acceptRefusal(t, peertest.Receive(t, done), AcceptAuthorization, true, denied)
	if f.seq != 1 {
		t.Fatal("a denied peer consumed a global sequence", f.seq)
	}
}

// tamperingWriter flips the last byte of its at-th write, without
// recomputing anything: the receiver's CRC or GCM check must catch it.
type tamperingWriter struct {
	net.Conn
	writes int
	at     int
}

func (w *tamperingWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == w.at {
		p = bytes.Clone(p)
		p[len(p)-1] ^= 1
	}
	return w.Conn.Write(p)
}

func TestAcceptRefusesSignatureSkew(t *testing.T) {
	// A peer signature over another transcript: the peer's HELLO claims a
	// different address for the acceptor than the one it signs.
	for _, mode := range []ConnectionMode{CRCMode, SecureMode} {
		f := newAcceptFixture(t, cephx.AES256K, mode)
		skew := messengertest.Key(t, cephx.AES256K, 0x77)
		f.policy.Verifier = func(_ uint8, mode ConnectionMode) Verifier {
			return testVerifier{&signatureSkew{skew, cephx.NewServiceVerifier(ceph.EntityTypeMgr, f.Lookup, cephx.ServiceOptions{Secure: mode == SecureMode})}}
		}
		client, server := messengertest.TCPPair(t)
		done := f.accept(server)
		_, _, _ = f.osdPeer(client, mode, osdIdent{id: 3})
		_ = client.Close()
		acceptRefusal(t, peertest.Receive(t, done), AcceptSignature, false, transport.ErrAuthentication)
	}
}
func TestAcceptRefusesCorruptSignatureFrame(t *testing.T) {
	// A peer signature corrupted on the wire fails the frame check: GCM in
	// secure mode, CRC in CRC mode. Neither publishes a session.
	for mode, cause := range map[ConnectionMode]error{SecureMode: transport.ErrAuthentication, CRCMode: transport.ErrCRC} {
		f := newAcceptFixture(t, cephx.AES256K, mode)
		client, server := messengertest.TCPPair(t)
		done := f.accept(server)
		const peerSignatureWrite = 5
		_, _, _ = f.osdPeer(&tamperingWriter{Conn: client, at: peerSignatureWrite}, mode, osdIdent{id: 3})
		_ = client.Close()
		acceptRefusal(t, peertest.Receive(t, done), AcceptSignature, false, cause)
	}
}
func TestAcceptStalledBanner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAcceptFixture(t, cephx.AES, CRCMode)
		client, server := net.Pipe()
		start := time.Now()
		policy := f.policy
		policy.Timeout = 200 * time.Millisecond
		_, _, err := Accept(context.Background(), server, policy)
		if !errors.Is(err, context.DeadlineExceeded) && !isTimeout(err) || time.Since(start) > 2*time.Second {
			t.Fatal("stalled handshake", err)
		}
		_ = client.Close()
	})
}
func TestAcceptCanceledBanner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAcceptFixture(t, cephx.AES, CRCMode)
		client, server := net.Pipe()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		policy := f.policy
		policy.Timeout = time.Minute
		done := make(chan error, 1)
		go func() { _, _, err := Accept(ctx, server, policy); done <- err }()
		synctest.Wait()
		cancel()
		if err := peertest.Receive(t, done); !errors.Is(err, context.Canceled) {
			t.Fatal("canceled handshake", err)
		}
		_ = client.Close()
	})
}
func TestAcceptCorruptHelloWrite(t *testing.T) {
	f := newAcceptFixture(t, cephx.AES, CRCMode)
	// Corrupting the acceptor's HELLO ends the handshake. Nothing is
	// published from a connection whose framing broke.
	client, server := messengertest.TCPPair(t)
	const acceptorHelloWrite = 2
	done := f.accept(&tamperingWriter{Conn: server, at: acceptorHelloWrite})
	_, _, _ = f.osdPeer(client, CRCMode, osdIdent{id: 3})
	_ = client.Close()
	if result := peertest.Receive(t, done); result.transport != nil || result.err == nil {
		t.Fatal("published after a corrupted hello", result.err)
	}
}

func isTimeout(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

// signatureSkew hands Accept a session key other than the one the peer
// holds, as if the transcript the peer signed were another one.
type signatureSkew struct {
	key cephx.Key
	*cephx.ServiceVerifier
}

func (s *signatureSkew) SessionKey() cephx.Key {
	return s.key
}

func TestAcceptPolicyIsComplete(t *testing.T) {
	f := newAcceptFixture(t, cephx.AES, CRCMode)
	for name, change := range map[string]func(*AcceptPolicy){
		"mode":      func(p *AcceptPolicy) { p.Mode = 3 },
		"addresses": func(p *AcceptPolicy) { p.Addresses = nil },
		"verifier":  func(p *AcceptPolicy) { p.Verifier = nil },
		"authorize": func(p *AcceptPolicy) { p.Authorize = nil },
		"required":  func(p *AcceptPolicy) { p.Peers = map[uint8]AcceptPeerFeatures{4: {testMgrOSDFeatures, 1 << 21}} },
		"peers":     func(p *AcceptPolicy) { p.Peers = nil },
		"supported": func(p *AcceptPolicy) {
			p.Peers = map[uint8]AcceptPeerFeatures{4: {testFeatures, testMgrOSDRequiredFeatures}}
		},
	} {
		policy := f.policy
		change(&policy)
		client, server := messengertest.TCPPair(t)
		policy.Timeout = time.Second
		want := "ceph messenger: incomplete accept policy"
		switch name {
		case "mode":
			want = "ceph messenger: invalid connection mode"
		case "required", "supported":
			want = "ceph messenger: invalid accept policy feature mask"
		}
		_, _, err := Accept(context.Background(), server, policy)
		var failure *AcceptError
		if !errors.As(err, &failure) || failure.Stage != AcceptBanner || failure.Err.Error() != want {
			t.Fatalf("%s: want %q before handshake, got %v", name, want, err)
		}
		if _, err := server.Write([]byte{0}); err == nil {
			t.Fatal(name, "left the connection open")
		}
		_ = client.Close()
	}
}
