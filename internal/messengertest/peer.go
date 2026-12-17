package messengertest

import (
	"bytes"
	"crypto/hmac"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// secureMode is msgr2 SECURE (2); CRC is 1.
const secureMode uint32 = 2

// recordingReader and recordingWriter record the transcript the peer signs.
type recordingReader struct {
	io.Reader
	active bool
	data   bytes.Buffer
}

func (r *recordingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if r.active && n > 0 {
		r.data.Write(p[:n])
	}
	return n, err
}

type recordingWriter struct {
	io.Writer
	active bool
	data   bytes.Buffer
}

func (w *recordingWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if w.active && n > 0 {
		w.data.Write(p[:n])
	}
	return n, err
}

// FixtureAuth is the session key and connection secret a scripted peer
// shares with the connecting side's test authenticator: a fixed AUTH_DONE
// without a CephX exchange.
type FixtureAuth struct {
	Key    cephx.Key
	Secret []byte
}

// FixtureAuthData is an AES-256 zero key and a 40-byte secret 0..39.
func FixtureAuthData() FixtureAuth {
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
	return FixtureAuth{Key: key, Secret: secret}
}

// PeerConfig scripts Peer. This peer simulates handshake faults, not
// independent Ceph interoperability.
type PeerConfig struct {
	BadSignature bool
	// ShortSignature sends a complete AUTH_SIGNATURE frame one byte short.
	ShortSignature bool
	// Mode is the connection mode AUTH_DONE selects; zero answers
	// AUTH_BAD_METHOD instead.
	Mode uint32
	// OfferedMode checks the client's single mode offer independently of the
	// deliberately selected mode used by mismatch tests. Zero means secure.
	OfferedMode     uint32
	ServerFlags     uint64
	ServerAddresses func(ceph.Address) []ceph.Address
	ServerAddrWire  []byte
	MalformedTag    transport.Tag
	AuthMore        bool
	AuthMorePayload []byte
	AuthMoreRounds  int
	PeerRole        uint8
	ServerID        uint64
	ServerCookie    uint64
	// ServerSupported and ServerRequired are SERVER_IDENT's masks, sent as
	// given (the callers fill their defaults).
	ServerSupported uint64
	ServerRequired  uint64
	IdentFeatures   func(uint64) error
	MissingFeatures *uint64
	// SelectedCompression sends a complete enabled selection, after checking
	// that the client did not offer it. Zero keeps the normal declined offer.
	SelectedCompression transport.CompressionAlgorithm
	// AcceptedCompression selects this method only if the client offered it
	// and then compresses the peer's own frames with it. Zero declines.
	AcceptedCompression transport.CompressionAlgorithm
	// BannerSupported replaces the peer banner's supported bits (default
	// REVISION_1|COMPRESSION). Without COMPRESSION no negotiation is expected.
	BannerSupported uint64
	AfterIdent      func(net.Conn, *transport.Reader, *transport.Writer) error
	// ClientHello and ClientIdent see the client's HELLO and CLIENT_IDENT
	// payloads before the peer answers them.
	ClientHello, ClientIdent func([]byte) error
}

// Peer is a scripted accepting msgr2.1 peer: banner, HELLO, one fixed
// AUTH_DONE (FixtureAuth), the transcript signatures, compression and
// SERVER_IDENT, with the faults PeerConfig selects. It owns and closes conn.
func Peer(conn net.Conn, a FixtureAuth, cfg PeerConfig) error {
	defer cleanuptest.Close(conn)
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	rx := &recordingReader{Reader: conn, active: true}
	tx := &recordingWriter{Writer: conn, active: true}
	banner := transport.Banner{Supported: 3, Required: 1}
	if cfg.BannerSupported != 0 {
		banner.Supported = cfg.BannerSupported
	}
	if _, err := transport.ReadBanner(rx, banner); err != nil {
		return err
	}
	if err := transport.WriteFull(tx, banner.Encode()); err != nil {
		return err
	}
	r, w := transport.NewReader(rx, 0), transport.NewWriter(tx, 0)
	write := func(tag transport.Tag, payload []byte) error {
		if cfg.MalformedTag == tag {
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
	if cfg.ClientHello != nil {
		if err := cfg.ClientHello(f.Segments[0]); err != nil {
			return err
		}
	}
	hello := wire.Encoder{}
	role := cfg.PeerRole
	if role == 0 {
		role = 1
	}
	hello.U8(role)
	codec.EncodeAddress(&hello, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.2:0")})
	if err := write(transport.Hello, hello.Data); err != nil {
		return err
	}
	if cfg.MalformedTag == transport.Hello {
		return nil
	}
	f, err = r.Read()
	if err != nil || f.Tag != transport.AuthRequest || len(f.Segments) != 1 {
		return errors.New("auth request")
	}
	offer := wire.NewDecoder(f.Segments[0])
	wanted := cfg.OfferedMode
	if wanted == 0 {
		wanted = secureMode
	}
	if offer.U32() != 2 || offer.U32() != 1 || offer.U32() != wanted {
		return errors.New("client did not offer exactly the requested CephX mode")
	}
	offer.Bytes()
	if err := offer.Done(); err != nil {
		return err
	}
	if cfg.Mode == 0 {
		e := wire.Encoder{}
		e.U32(2)
		rejection := int32(-13)
		e.U32(uint32(rejection))
		e.U32(1)
		e.U32(2)
		e.U32(1)
		e.U32(2)
		if cfg.BadSignature {
			e.Data = e.Data[:len(e.Data)-1]
		}
		return write(transport.AuthBadMethod, e.Data)
	}
	if cfg.AuthMore || cfg.MalformedTag == transport.AuthReplyMore {
		more := wire.Encoder{}
		more.Bytes(cfg.AuthMorePayload)
		return write(transport.AuthReplyMore, more.Data)
	}
	if cfg.AuthMoreRounds > 0 {
		for range cfg.AuthMoreRounds {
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
	done.U32(cfg.Mode)
	done.Bytes(nil)
	if err := write(transport.AuthDone, done.Data); err != nil {
		return err
	}
	if cfg.Mode != wanted || cfg.MalformedTag == transport.AuthDone {
		return nil
	}
	signature := a.Key.Signature(rx.data.Bytes())
	expected := a.Key.Signature(tx.data.Bytes())
	rx.active, tx.active = false, false
	if wanted == secureMode {
		if err := r.EnableSecure(a.Secret[:16], a.Secret[28:40]); err != nil {
			return err
		}
		if err := w.EnableSecure(a.Secret[:16], a.Secret[16:28]); err != nil {
			return err
		}
	}
	f, err = r.Read()
	if err != nil {
		return err
	}
	if f.Tag != transport.AuthSignature || !hmac.Equal(expected, f.Segments[0]) {
		return errors.New("client transcript signature")
	}
	if cfg.BadSignature {
		signature[0] ^= 1
	}
	if cfg.ShortSignature {
		signature = signature[:len(signature)-1]
	}
	if err := w.Write(transport.Frame{Tag: transport.AuthSignature, Segments: [][]byte{signature}}); err != nil {
		return err
	}
	if cfg.BadSignature || cfg.ShortSignature {
		return nil
	}
	if banner.Supported&transport.Compression == 0 {
		return peerIdent(conn, r, w, write, cfg)
	}
	f, err = r.Read()
	if err != nil || f.Tag != transport.CompressionRequest {
		return errors.New("compression negotiation")
	}
	if cfg.AcceptedCompression != transport.CompAlgNone {
		request := wire.NewDecoder(f.Segments[0])
		enabled := request.Bool()
		offered := false
		for range request.Count(4, 16) {
			if transport.CompressionAlgorithm(request.U32()) == cfg.AcceptedCompression {
				offered = true
			}
		}
		if err := request.Done(); err != nil || !enabled || !offered || len(f.Segments) != 1 {
			return errors.New("client did not offer the accepted compression method")
		}
		selection := wire.Encoder{}
		selection.U8(1)
		selection.U32(uint32(cfg.AcceptedCompression))
		if err := write(transport.CompressionDone, selection.Data); err != nil {
			return err
		}
		if err := r.EnableCompression(cfg.AcceptedCompression); err != nil {
			return err
		}
		if err := w.EnableCompression(cfg.AcceptedCompression, 0); err != nil {
			return err
		}
		return peerIdent(conn, r, w, write, cfg)
	}
	if cfg.SelectedCompression != transport.CompAlgNone {
		if len(f.Segments) != 1 {
			return errors.New("compression request segments")
		}
		request := wire.NewDecoder(f.Segments[0])
		enabled := request.Bool()
		count := request.Count(4, 16)
		for range count {
			if method := transport.CompressionAlgorithm(request.U32()); enabled && method == cfg.SelectedCompression {
				return errors.New("refusal test selected an offered compression method")
			}
		}
		if err := request.Done(); err != nil {
			return err
		}
		selection := wire.Encoder{}
		selection.U8(1)
		selection.U32(uint32(cfg.SelectedCompression))
		return write(transport.CompressionDone, selection.Data)
	}
	e := wire.Encoder{}
	e.U8(0)
	e.U32(0)
	if err := write(transport.CompressionDone, e.Data); err != nil {
		return err
	}
	if cfg.MalformedTag == transport.CompressionDone {
		return nil
	}
	return peerIdent(conn, r, w, write, cfg)
}

// peerIdent answers CLIENT_IDENT and runs afterIdent.
func peerIdent(conn net.Conn, r *transport.Reader, w *transport.Writer, write func(transport.Tag, []byte) error, cfg PeerConfig) error {
	f, err := r.Read()
	if err != nil || f.Tag != transport.ClientIdent {
		return errors.New("client ident")
	}
	if cfg.ClientIdent != nil {
		if err := cfg.ClientIdent(f.Segments[0]); err != nil {
			return err
		}
	}
	d := wire.NewDecoder(f.Segments[0])
	codec.DecodeAddresses(d)
	target := codec.DecodeAddress(d)
	d.U64()
	d.U64()
	clientFeatures := d.U64()
	if cfg.IdentFeatures != nil {
		if err := cfg.IdentFeatures(clientFeatures); err != nil {
			return err
		}
	}
	if d.Err() != nil {
		return d.Err()
	}
	if cfg.MissingFeatures != nil {
		missing := wire.Encoder{}
		missing.U64(*cfg.MissingFeatures)
		return write(transport.IdentMissingFeatures, missing.Data)
	}
	if cfg.MalformedTag == transport.IdentMissingFeatures {
		missing := wire.Encoder{}
		missing.U64(1)
		return write(transport.IdentMissingFeatures, missing.Data)
	}
	addresses := []ceph.Address{target}
	if cfg.ServerAddresses != nil {
		addresses = cfg.ServerAddresses(target)
	}
	ident := wire.Encoder{}
	if cfg.ServerAddrWire == nil {
		codec.EncodeAddresses(&ident, addresses)
	} else {
		ident.Raw(cfg.ServerAddrWire)
	}
	ident.U64(cfg.ServerID)
	ident.U64(1)
	ident.U64(cfg.ServerSupported)
	ident.U64(cfg.ServerRequired)
	ident.U64(cfg.ServerFlags)
	ident.U64(cfg.ServerCookie)
	if err := write(transport.ServerIdent, ident.Data); err != nil {
		return err
	}
	if cfg.MalformedTag == transport.ServerIdent {
		return nil
	}
	if cfg.AfterIdent != nil {
		return cfg.AfterIdent(conn, r, w)
	}
	_, err = r.Read()
	return err
}

// FreshMDSPeerConfig scripts FreshMDSPeer, a source-derived synthetic service peer, not a native MDS oracle. In addition
// to the Messenger transcript it opens actual ServiceAuth proof ciphertext and
// checks service 0x02, identity, ticket and the authorizer-v2 challenge response.
// It sends no application message.
type FreshMDSPeerConfig struct {
	Role                uint8
	Rank, Flags, Cookie uint64
	Supported, Required uint64
	// ClientSupported and ClientRequired are the CLIENT_IDENT masks the
	// peer requires.
	ClientSupported, ClientRequired uint64
	Selected                        uint32
	Addresses                       func(ceph.Address) []ceph.Address
	BadNonce, BadSignature          bool
	LegacyReply                     bool
	TruncateIdent                   int
	IdentTag                        transport.Tag
	IdentPayload                    []byte
	ClientIdent                     func(ceph.Address, uint64, uint64, uint64, uint64) error
	BeforeServerIdent, AfterIdent   func(*transport.Reader, *transport.Writer) error
	// Reconnect, when set, replaces ClientIdent handling: it receives the
	// first post-authentication frame (expected SESSION_RECONNECT).
	Reconnect func(transport.Frame, *transport.Reader, *transport.Writer) error
}

// FreshMDSNoTraffic succeeds only if the client sends nothing more.
func FreshMDSNoTraffic(r *transport.Reader) error {
	f, err := r.Read()
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("fresh MDS emitted unexpected control or application tag %d", f.Tag)
}

// FreshMDSKey is the fixed MDS session key of kind.
func FreshMDSKey(kind uint16) (cephx.Key, error) {
	n := 16
	if kind == cephx.AES256K {
		n = 32
	}
	e := wire.Encoder{}
	e.U16(kind)
	e.U32(0)
	e.U32(0)
	e.U16(uint16(n))
	e.Raw(bytes.Repeat([]byte{0x71}, n))
	return cephx.ParseKey(base64.StdEncoding.EncodeToString(e.Data))
}

// FreshMDSAuthorizer is a CephX MDS authorizer of client.fresh-mds (global
// ID 42) whose proofs FreshMDSPeer checks, with the FixtureAuth of its key
// and, in secure mode (2), a 40-byte secret.
func FreshMDSAuthorizer(kind uint16, mode uint32) (*cephx.Authorizer, FixtureAuth, error) {
	key, err := FreshMDSKey(kind)
	if err != nil {
		return nil, FixtureAuth{}, err
	}
	c, err := cephx.NewClient("client.fresh-mds", key, ceph.EntityTypeAuth|ceph.EntityTypeMgr|ceph.EntityTypeMDS)
	if err != nil {
		return nil, FixtureAuth{}, err
	}
	c.GlobalID = 42
	c.Tickets[ceph.EntityTypeMDS] = cephx.Ticket{Key: key, SecretID: 7, Blob: []byte("MDS ticket"), Expires: time.Now().Add(time.Hour)}
	a, err := c.Authorizer(ceph.EntityTypeMDS)
	fixture := FixtureAuth{Key: key}
	if mode == secureMode {
		fixture.Secret = make([]byte, 40)
		for i := range fixture.Secret {
			fixture.Secret[i] = byte(i + 1)
		}
	}
	return a, fixture, err
}

func freshMDSProof(key cephx.Key, payload []byte, challenge bool, nonce uint64) (uint64, error) {
	d := wire.NewDecoder(payload)
	if d.U8() != 1 || d.U64() != 42 || d.U32() != 0x02 || d.U8() != 1 || d.U64() != 7 || !bytes.Equal(d.Bytes(), []byte("MDS ticket")) {
		return 0, errors.New("wrong MDS service, ticket or identity")
	}
	proof := d.Bytes()
	if err := d.Done(); err != nil {
		return 0, err
	}
	plain, err := key.Open(0x10, proof)
	if err != nil {
		return 0, err
	}
	d = wire.NewDecoder(plain)
	version, gotNonce, challenged, response := d.U8(), d.U64(), d.Bool(), d.U64()
	if err := d.Done(); err != nil {
		return 0, err
	}
	if version != 2 || challenged != challenge || (challenge && (gotNonce != nonce || response != 58)) || (!challenge && response != 0) {
		return 0, errors.New("invalid MDS authorizer-v2 proof")
	}
	return gotNonce, nil
}

// FreshMDSPeer is a scripted MDS accepting a fresh stateful session in mode:
// it opens the authorizer proofs, challenges once and answers SERVER_IDENT
// as cfg selects. It owns and closes conn.
func FreshMDSPeer(conn net.Conn, fixture FixtureAuth, mode uint32, cfg FreshMDSPeerConfig) error {
	defer cleanuptest.Close(conn)
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	rx := &recordingReader{Reader: conn, active: true}
	tx := &recordingWriter{Writer: conn, active: true}
	banner := transport.Banner{Supported: transport.Revision1 | transport.Compression, Required: transport.Revision1}
	if _, err := transport.ReadBanner(rx, banner); err != nil {
		return err
	}
	if err := transport.WriteFull(tx, banner.Encode()); err != nil {
		return err
	}
	r, w := transport.NewReader(rx, 4096), transport.NewWriter(tx, 4096)
	write := func(tag transport.Tag, p []byte) error {
		return w.Write(transport.Frame{Tag: tag, Segments: [][]byte{p}})
	}
	f, err := r.Read()
	if err != nil {
		return err
	}
	if f.Tag != transport.Hello || len(f.Segments) != 1 {
		return errors.New("client did not send HELLO")
	}
	d := wire.NewDecoder(f.Segments[0])
	clientRole := d.U8()
	codec.DecodeAddress(d)
	if err := d.Done(); err != nil || clientRole != 8 {
		return errors.New("invalid CLIENT hello")
	}
	e := wire.Encoder{}
	e.U8(cfg.Role)
	codec.EncodeAddress(&e, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.2:0")})
	if err := write(transport.Hello, e.Data); err != nil {
		return err
	}
	if cfg.Role != 2 {
		return FreshMDSNoTraffic(r)
	}
	f, err = r.Read()
	if err != nil {
		return err
	}
	if f.Tag != transport.AuthRequest || len(f.Segments) != 1 {
		return errors.New("missing MDS service auth request")
	}
	d = wire.NewDecoder(f.Segments[0])
	method, n, offered := d.U32(), d.U32(), d.U32()
	payload := d.Bytes()
	if err := d.Done(); err != nil || method != 2 || n != 1 || offered != mode {
		return errors.New("MDS auth method or mode changed")
	}
	nonce, err := freshMDSProof(fixture.Key, payload, false, 0)
	if err != nil {
		return err
	}
	challenge := wire.Encoder{}
	challenge.U8(1)
	challenge.U64(57)
	cipher, err := fixture.Key.Seal(0x11, challenge.Data)
	if err != nil {
		return err
	}
	e = wire.Encoder{}
	e.Bytes(cipher)
	if err := write(transport.AuthReplyMore, e.Data); err != nil {
		return err
	}
	f, err = r.Read()
	if err != nil {
		return err
	}
	if f.Tag != transport.AuthRequestMore || len(f.Segments) != 1 {
		return errors.New("missing MDS authorizer challenge response")
	}
	d = wire.NewDecoder(f.Segments[0])
	payload = d.Bytes()
	if err := d.Done(); err != nil {
		return err
	}
	if _, err := freshMDSProof(fixture.Key, payload, true, nonce); err != nil {
		return err
	}
	reply := wire.Encoder{}
	if cfg.LegacyReply {
		reply.U8(1)
	} else {
		reply.U8(2)
	}
	if cfg.BadNonce {
		nonce++
	}
	reply.U64(nonce + 1)
	if !cfg.LegacyReply {
		reply.Bytes(fixture.Secret)
	}
	cipher, err = fixture.Key.Seal(0x12, reply.Data)
	if err != nil {
		return err
	}
	envelope := wire.Encoder{}
	envelope.Bytes(cipher)
	selected := cfg.Selected
	if selected == 0 {
		selected = mode
	}
	e = wire.Encoder{}
	e.U64(42)
	e.U32(selected)
	e.Bytes(envelope.Data)
	if err := write(transport.AuthDone, e.Data); err != nil {
		return err
	}
	if selected != mode || cfg.BadNonce || (cfg.LegacyReply && mode == secureMode) {
		return FreshMDSNoTraffic(r)
	}
	sig, expected := fixture.Key.Signature(rx.data.Bytes()), fixture.Key.Signature(tx.data.Bytes())
	rx.active, tx.active = false, false
	if mode == secureMode {
		if err := r.EnableSecure(fixture.Secret[:16], fixture.Secret[28:40]); err != nil {
			return err
		}
		if err := w.EnableSecure(fixture.Secret[:16], fixture.Secret[16:28]); err != nil {
			return err
		}
	}
	f, err = r.Read()
	if err != nil {
		return err
	}
	if f.Tag != transport.AuthSignature || len(f.Segments) != 1 || !hmac.Equal(expected, f.Segments[0]) {
		return errors.New("invalid MDS client transcript signature")
	}
	if cfg.BadSignature {
		sig[0] ^= 1
	}
	if err := write(transport.AuthSignature, sig); err != nil {
		return err
	}
	if cfg.BadSignature {
		return FreshMDSNoTraffic(r)
	}
	f, err = r.Read()
	if err != nil {
		return err
	}
	// The client offers compression on CRC connections (is_compress=1 and a
	// method list); accept either that or a no-compression request, and answer
	// that no compression is used so the handshake stays the test's focus.
	if f.Tag != transport.CompressionRequest || len(f.Segments) != 1 || len(f.Segments[0]) < 5 {
		return errors.New("unexpected MDS compression offer")
	}
	if err := write(transport.CompressionDone, []byte{0, 0, 0, 0, 0}); err != nil {
		return err
	}
	f, err = r.Read()
	if err != nil {
		return err
	}
	if cfg.Reconnect != nil {
		return cfg.Reconnect(f, r, w)
	}
	if f.Tag != transport.ClientIdent || len(f.Segments) != 1 {
		return errors.New("fresh MDS did not send ClientIdent")
	}
	d = wire.NewDecoder(f.Segments[0])
	clientAddresses := codec.DecodeAddresses(d)
	target := codec.DecodeAddress(d)
	globalID, globalSeq := d.U64(), d.U64()
	supported, required, flags, cookie := d.U64(), d.U64(), d.U64(), d.U64()
	if err := d.Done(); err != nil {
		return err
	}
	if len(clientAddresses) != 1 || globalID != 42 || flags != 0 || cookie == 0 || supported != cfg.ClientSupported || required != cfg.ClientRequired {
		return fmt.Errorf("invalid fresh MDS ClientIdent masks/flags/cookie or identity")
	}
	if cfg.ClientIdent != nil {
		if err := cfg.ClientIdent(clientAddresses[0], globalSeq, supported, required, cookie); err != nil {
			return err
		}
	}
	if cfg.BeforeServerIdent != nil {
		return cfg.BeforeServerIdent(r, w)
	}
	if cfg.IdentTag != 0 {
		if err := write(cfg.IdentTag, cfg.IdentPayload); err != nil {
			return err
		}
		return FreshMDSNoTraffic(r)
	}
	addresses := []ceph.Address{target}
	if cfg.Addresses != nil {
		addresses = cfg.Addresses(target)
	}
	e = wire.Encoder{}
	codec.EncodeAddresses(&e, addresses)
	e.U64(cfg.Rank)
	e.U64(19)
	e.U64(cfg.Supported)
	e.U64(cfg.Required)
	e.U64(cfg.Flags)
	e.U64(cfg.Cookie)
	if cfg.TruncateIdent > 0 {
		e.Data = e.Data[:len(e.Data)-cfg.TruncateIdent]
	}
	if err := write(transport.ServerIdent, e.Data); err != nil {
		return err
	}
	if cfg.AfterIdent != nil {
		return cfg.AfterIdent(r, w)
	}
	return FreshMDSNoTraffic(r)
}

// PeerUntilDisconnect serves a test that expects the client to end the handshake.
func PeerUntilDisconnect(conn net.Conn, a FixtureAuth, cfg PeerConfig) { _ = Peer(conn, a, cfg) }
