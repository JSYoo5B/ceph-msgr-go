package messenger

import (
	"context"
	"crypto/hmac"
	"encoding/base64"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type fixtureAuth struct {
	key    cephx.Key
	secret []byte
}

func (a fixtureAuth) Initial() ([]byte, error)    { return []byte{10}, nil }
func (a fixtureAuth) More([]byte) ([]byte, error) { return nil, errors.New("unexpected challenge") }
func (a fixtureAuth) Done(uint64, []byte, bool) (cephx.Key, []byte, error) {
	return a.key, a.secret, nil
}

func fixtureAuthData() fixtureAuth {
	e := wire.Encoder{}
	e.U16(2)
	e.U32(0)
	e.U32(0)
	e.U16(32)
	e.Raw(make([]byte, 32))
	key, _ := cephx.ParseKey(base64.StdEncoding.EncodeToString(e.Data))
	secret := make([]byte, 40)
	for i := range secret {
		secret[i] = byte(i)
	}
	return fixtureAuth{key: key, secret: secret}
}

// This peer simulates handshake faults, not independent Ceph interoperability.
type handshakePeerConfig struct {
	badSignature bool
	// shortSignature sends a complete AUTH_SIGNATURE frame one byte short.
	shortSignature bool
	mode           uint32
	// offeredMode checks the client's single mode offer independently of the
	// deliberately selected mode used by mismatch tests. Zero means secure.
	offeredMode     ConnectionMode
	serverFlags     uint64
	serverAddresses func(ceph.Address) []ceph.Address
	serverAddrWire  []byte
	malformedTag    transport.Tag
	authMore        bool
	authMorePayload []byte
	authMoreRounds  int
	peerRole        uint8
	serverID        uint64
	serverCookie    uint64
	serverSupported uint64
	serverRequired  uint64
	identFeatures   func(uint64) error
	missingFeatures *uint64
	// selectedCompression sends a complete enabled selection, after checking
	// that the client did not offer it. Zero keeps the normal declined offer.
	selectedCompression transport.CompressionAlgorithm
	// acceptedCompression selects this method only if the client offered it
	// and then compresses the peer's own frames with it. Zero declines.
	acceptedCompression transport.CompressionAlgorithm
	// bannerSupported replaces the peer banner's supported bits (default
	// REVISION_1|COMPRESSION). Without COMPRESSION no negotiation is expected.
	bannerSupported uint64
	afterIdent      func(net.Conn, *transport.Reader, *transport.Writer) error
	// clientHello and clientIdent see the client's HELLO and CLIENT_IDENT
	// payloads before the peer answers them.
	clientHello, clientIdent func([]byte) error
}

func handshakePeer(conn net.Conn, a fixtureAuth, cfg handshakePeerConfig) error {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	rx := &recordingReader{Reader: conn, active: true}
	tx := &recordingWriter{Writer: conn, active: true}
	banner := transport.Banner{Supported: 3, Required: 1}
	if cfg.bannerSupported != 0 {
		banner.Supported = cfg.bannerSupported
	}
	if _, err := transport.ReadBanner(rx, banner); err != nil {
		return err
	}
	if err := transport.WriteFull(tx, banner.Encode()); err != nil {
		return err
	}
	r, w := transport.NewReader(rx, 0), transport.NewWriter(tx, 0)
	write := func(tag transport.Tag, payload []byte) error {
		if cfg.malformedTag == tag {
			payload = payload[:len(payload)-1]
			if tag == transport.AuthBadMethod {
				payload = payload[:4]
			}
		}
		return w.Write(transport.Frame{Tag: tag, Segments: [][]byte{payload}})
	}
	f, err := r.Read()
	if err != nil || f.Tag != transport.Hello {
		return errors.New("client hello")
	}
	if cfg.clientHello != nil {
		if err := cfg.clientHello(f.Segments[0]); err != nil {
			return err
		}
	}
	hello := wire.Encoder{}
	role := cfg.peerRole
	if role == 0 {
		role = 1
	}
	hello.U8(role)
	ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.2:0")}.Encode(&hello)
	if err := write(transport.Hello, hello.Data); err != nil {
		return err
	}
	if cfg.malformedTag == transport.Hello {
		return nil
	}
	f, err = r.Read()
	if err != nil || f.Tag != transport.AuthRequest || len(f.Segments) != 1 {
		return errors.New("auth request")
	}
	offer := wire.NewDecoder(f.Segments[0])
	wanted := cfg.offeredMode
	if wanted == 0 {
		wanted = SecureMode
	}
	if offer.U32() != 2 || offer.U32() != 1 || offer.U32() != uint32(wanted) {
		return errors.New("client did not offer exactly the requested CephX mode")
	}
	offer.Bytes()
	if err := offer.Done(); err != nil {
		return err
	}
	if cfg.mode == 0 {
		e := wire.Encoder{}
		e.U32(2)
		rejection := int32(-13)
		e.U32(uint32(rejection))
		e.U32(1)
		e.U32(2)
		e.U32(1)
		e.U32(2)
		if cfg.badSignature {
			e.Data = e.Data[:len(e.Data)-1]
		}
		return write(transport.AuthBadMethod, e.Data)
	}
	if cfg.authMore || cfg.malformedTag == transport.AuthReplyMore {
		more := wire.Encoder{}
		more.Bytes(cfg.authMorePayload)
		return write(transport.AuthReplyMore, more.Data)
	}
	if cfg.authMoreRounds > 0 {
		for range cfg.authMoreRounds {
			more := wire.Encoder{}
			more.Bytes(nil)
			if err := write(transport.AuthReplyMore, more.Data); err != nil {
				return err
			}
			if f, err := r.Read(); err != nil || f.Tag != transport.AuthRequestMore {
				return errors.New("client authentication continuation")
			}
		}
		if _, err := r.Read(); err == nil {
			return errors.New("client proceeded without AUTH_DONE")
		}
		return nil
	}
	done := wire.Encoder{}
	done.U64(42)
	done.U32(cfg.mode)
	done.Bytes(nil)
	if err := write(transport.AuthDone, done.Data); err != nil {
		return err
	}
	if cfg.mode != uint32(wanted) || cfg.malformedTag == transport.AuthDone {
		return nil
	}
	signature := a.key.Signature(rx.data.Bytes())
	expected := a.key.Signature(tx.data.Bytes())
	rx.active, tx.active = false, false
	if wanted == SecureMode {
		r.EnableSecure(a.secret[:16], a.secret[28:40])
		w.EnableSecure(a.secret[:16], a.secret[16:28])
	}
	f, err = r.Read()
	if err != nil {
		return err
	}
	if f.Tag != transport.AuthSignature || !hmac.Equal(expected, f.Segments[0]) {
		return errors.New("client transcript signature")
	}
	if cfg.badSignature {
		signature[0] ^= 1
	}
	if cfg.shortSignature {
		signature = signature[:len(signature)-1]
	}
	if err := w.Write(transport.Frame{Tag: transport.AuthSignature, Segments: [][]byte{signature}}); err != nil {
		return err
	}
	if cfg.badSignature || cfg.shortSignature {
		return nil
	}
	if banner.Supported&transport.Compression == 0 {
		return handshakePeerIdent(conn, r, w, write, cfg)
	}
	f, err = r.Read()
	if err != nil || f.Tag != transport.CompressionRequest {
		return errors.New("compression negotiation")
	}
	if cfg.acceptedCompression != transport.CompAlgNone {
		request := wire.NewDecoder(f.Segments[0])
		enabled := request.Bool()
		offered := false
		for range request.Count(4, 16) {
			if transport.CompressionAlgorithm(request.U32()) == cfg.acceptedCompression {
				offered = true
			}
		}
		if err := request.Done(); err != nil || !enabled || !offered || len(f.Segments) != 1 {
			return errors.New("client did not offer the accepted compression method")
		}
		selection := wire.Encoder{}
		selection.U8(1)
		selection.U32(uint32(cfg.acceptedCompression))
		if err := write(transport.CompressionDone, selection.Data); err != nil {
			return err
		}
		if err := r.EnableCompression(cfg.acceptedCompression); err != nil {
			return err
		}
		if err := w.EnableCompression(cfg.acceptedCompression, 0); err != nil {
			return err
		}
		return handshakePeerIdent(conn, r, w, write, cfg)
	}
	if cfg.selectedCompression != transport.CompAlgNone {
		if len(f.Segments) != 1 {
			return errors.New("compression request segments")
		}
		request := wire.NewDecoder(f.Segments[0])
		enabled := request.Bool()
		count := request.Count(4, 16)
		for range count {
			if method := transport.CompressionAlgorithm(request.U32()); enabled && method == cfg.selectedCompression {
				return errors.New("refusal test selected an offered compression method")
			}
		}
		if err := request.Done(); err != nil {
			return err
		}
		selection := wire.Encoder{}
		selection.U8(1)
		selection.U32(uint32(cfg.selectedCompression))
		return write(transport.CompressionDone, selection.Data)
	}
	e := wire.Encoder{}
	e.U8(0)
	e.U32(0)
	if err := write(transport.CompressionDone, e.Data); err != nil {
		return err
	}
	if cfg.malformedTag == transport.CompressionDone {
		return nil
	}
	return handshakePeerIdent(conn, r, w, write, cfg)
}

// handshakePeerIdent answers CLIENT_IDENT and runs afterIdent.
func handshakePeerIdent(conn net.Conn, r *transport.Reader, w *transport.Writer, write func(transport.Tag, []byte) error, cfg handshakePeerConfig) error {
	f, err := r.Read()
	if err != nil || f.Tag != transport.ClientIdent {
		return errors.New("client ident")
	}
	if cfg.clientIdent != nil {
		if err := cfg.clientIdent(f.Segments[0]); err != nil {
			return err
		}
	}
	d := wire.NewDecoder(f.Segments[0])
	ceph.DecodeAddresses(d)
	target := ceph.DecodeAddress(d)
	d.U64()
	d.U64()
	clientFeatures := d.U64()
	if cfg.identFeatures != nil {
		if err := cfg.identFeatures(clientFeatures); err != nil {
			return err
		}
	}
	if d.Err() != nil {
		return d.Err()
	}
	if cfg.missingFeatures != nil {
		missing := wire.Encoder{}
		missing.U64(*cfg.missingFeatures)
		return write(transport.IdentMissingFeatures, missing.Data)
	}
	if cfg.malformedTag == transport.IdentMissingFeatures {
		missing := wire.Encoder{}
		missing.U64(1)
		return write(transport.IdentMissingFeatures, missing.Data)
	}
	addresses := []ceph.Address{target}
	if cfg.serverAddresses != nil {
		addresses = cfg.serverAddresses(target)
	}
	ident := wire.Encoder{}
	if cfg.serverAddrWire == nil {
		ceph.EncodeAddresses(&ident, addresses)
	} else {
		ident.Raw(cfg.serverAddrWire)
	}
	ident.U64(cfg.serverID)
	ident.U64(1)
	supported, required := cfg.serverSupported, cfg.serverRequired
	if supported == 0 {
		supported = Features
	}
	if required == 0 {
		required = RequiredFeatures
	}
	ident.U64(supported)
	ident.U64(required)
	ident.U64(cfg.serverFlags)
	ident.U64(cfg.serverCookie)
	if err := write(transport.ServerIdent, ident.Data); err != nil {
		return err
	}
	if cfg.malformedTag == transport.ServerIdent {
		return nil
	}
	if cfg.afterIdent != nil {
		return cfg.afterIdent(conn, r, w)
	}
	_, err = r.Read()
	return err
}

func TestAuthenticatedHandshakeAndContextLifetime(t *testing.T) {
	client, server := net.Pipe()
	a := fixtureAuthData()
	peerDone := make(chan error, 1)
	go func() { peerDone <- handshakePeer(server, a, handshakePeerConfig{mode: 2, serverFlags: 1}) }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tr, err := Handshake(ctx, client, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}, 1, 0, a, SecureMode, 4096, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Conn.Close()
	cancel()
	if err := tr.Writer.Write(transport.Frame{Tag: transport.Ack, Segments: [][]byte{make([]byte, 8)}}); err != nil {
		t.Fatal("Dial context closed established connection", err)
	}
	if err := <-peerDone; err != nil {
		t.Fatal(err)
	}
}

func TestHandshakeRejectsTamperingAndDowngrade(t *testing.T) {
	for _, tc := range []struct {
		bad  bool
		mode uint32
	}{{true, 2}, {false, 1}} {
		client, server := net.Pipe()
		a := fixtureAuthData()
		done := make(chan error, 1)
		go func() {
			done <- handshakePeer(server, a, handshakePeerConfig{badSignature: tc.bad, mode: tc.mode, serverFlags: 1})
		}()
		_, err := Handshake(context.Background(), client, ceph.Address{Type: 2}, 1, 0, a, SecureMode, 4096, time.Second)
		if err == nil {
			t.Fatal("unsafe handshake accepted")
		}
		if tc.bad && !errors.Is(err, transport.ErrAuthentication) {
			t.Fatal(err)
		}
		<-done
	}
}

func TestHandshakeCancellation(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Handshake(ctx, client, ceph.Address{Type: 2}, 1, 0, fixtureAuthData(), SecureMode, 4096, time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestAuthenticationRejectionPreservesCodeAndValidatesFrame(t *testing.T) {
	for _, malformed := range []bool{false, true} {
		client, peer := net.Pipe()
		done := make(chan error, 1)
		go func() {
			done <- handshakePeer(peer, fixtureAuthData(), handshakePeerConfig{badSignature: malformed, serverFlags: 1})
		}()
		_, err := Handshake(context.Background(), client, ceph.Address{Type: 2}, 1, 0, fixtureAuthData(), SecureMode, 4096, time.Second)
		var rejected *cephx.AuthenticationError
		if err == nil || errors.As(err, &rejected) == malformed {
			t.Fatal("rejection or malformed frame misclassified", err)
		}
		if !malformed && (rejected.Method != 2 || rejected.Code != -13) {
			t.Fatal(rejected)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestHandshakeRejectsUnsupportedSessionFlags(t *testing.T) {
	for _, flags := range []uint64{0, 3} {
		client, server := net.Pipe()
		done := make(chan error, 1)
		auth := fixtureAuthData()
		go func() { done <- handshakePeer(server, auth, handshakePeerConfig{mode: 2, serverFlags: flags}) }()
		peerTransport, err := Handshake(context.Background(), client, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}, 1, 0, auth, SecureMode, 4096, time.Second)
		if peerTransport != nil {
			peerTransport.Conn.Close()
		}
		<-done
		if !errors.Is(err, transport.ErrFeatures) {
			t.Fatalf("unimplemented session flags %#x were not rejected: %v", flags, err)
		}
	}
}

func TestHandshakeValidatesServerAddressIdentity(t *testing.T) {
	target := ceph.Address{Type: 2, Nonce: 1234, Endpoint: netip.MustParseAddrPort("[2001:db8::1]:3300"), FlowInfo: 17, ScopeID: 8}
	for _, tc := range []struct {
		name      string
		addresses func(ceph.Address) []ceph.Address
		accepted  bool
	}{
		{"missing", func(ceph.Address) []ceph.Address { return nil }, false},
		{"IP", func(a ceph.Address) []ceph.Address {
			a.Endpoint = netip.MustParseAddrPort("[2001:db8::2]:3300")
			return []ceph.Address{a}
		}, false},
		{"port", func(a ceph.Address) []ceph.Address {
			a.Endpoint = netip.AddrPortFrom(a.Endpoint.Addr(), 3301)
			return []ceph.Address{a}
		}, false},
		{"type", func(a ceph.Address) []ceph.Address { a.Type = 1; return []ceph.Address{a} }, false},
		{"nonce", func(a ceph.Address) []ceph.Address { a.Nonce++; return []ceph.Address{a} }, false},
		{"flow", func(a ceph.Address) []ceph.Address { a.FlowInfo++; return []ceph.Address{a} }, false},
		{"scope", func(a ceph.Address) []ceph.Address { a.ScopeID++; return []ceph.Address{a} }, false},
		{"target among other addresses", func(a ceph.Address) []ceph.Address { other := a; other.Nonce++; return []ceph.Address{other, a} }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, peer := net.Pipe()
			done := make(chan error, 1)
			auth := fixtureAuthData()
			go func() {
				done <- handshakePeer(peer, auth, handshakePeerConfig{mode: 2, serverFlags: 1, serverAddresses: tc.addresses})
			}()
			peerTransport, err := Handshake(context.Background(), client, target, 1, 0, auth, SecureMode, 4096, time.Second)
			if peerTransport != nil {
				peerTransport.Conn.Close()
			}
			<-done
			if tc.accepted {
				if err != nil {
					t.Fatal("matching target was rejected", err)
				}
			} else if !errors.Is(err, transport.ErrAuthentication) {
				t.Fatal("unexpected server address was accepted or misclassified", err)
			}
		})
	}
}
