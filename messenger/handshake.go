package messenger

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/framelink"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// RequiredFeatures is MSG_ADDR2 (bit 59), which msgr2 itself requires of
// every peer (ProtocolV2 msgr2_required): every required mask a dialing or
// accepting side sends contains it.
const RequiredFeatures uint64 = 1 << 59

const sessionFlagLossy uint64 = 1 // CEPH_MSG_CONNECT_LOSSY

// ConnectionMode is the msgr2 connection mode, as AUTH_REQUEST offers and
// AUTH_DONE selects it. Only one mode is offered; authentication may not
// substitute a different mode. Zero is no mode: a configuration of this
// package refuses it, while an options field of a client or daemon package
// documents zero as SecureMode.
type ConnectionMode uint32

const (
	// CRCMode uses unencrypted frames protected by CRC32C after
	// authentication and transcript verification. CRC32C detects
	// corruption; it does not provide cryptographic integrity for subsequent
	// traffic.
	CRCMode ConnectionMode = 1
	// SecureMode encrypts and authenticates frames with AES-GCM.
	SecureMode ConnectionMode = 2
)

// This optional internal seam reports only local protocol-write facts. A full
// write is not server acceptance. No frame bytes or errors reach the observer.
type authWriteObserver interface {
	AuthWriteObserved(transport.Tag, int, bool)
}

func authPayloadError(err error) error {
	// Authenticators can also fail while generating local proofs. Mark only
	// peer encoding failures whose EOF could otherwise resemble network loss;
	// explicit rejection and local/cryptographic errors retain their classes.
	var rejection *ceph.AuthenticationError
	if !errors.As(err, &rejection) && (errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, wire.ErrVersion)) {
		return fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	return err
}

type recordingReader struct {
	io.Reader
	active bool
	data   bytes.Buffer
	err    error
}

func (r *recordingReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	if r.active {
		remaining := (1 << 20) - r.data.Len()
		if len(p) > remaining {
			if remaining == 0 {
				r.err = wire.ErrLimit
				return 0, r.err
			}
			// io.ReadFull discards errors when n fills its request. Read only
			// bytes that fit, then fail the next read before consuming any
			// bytes omitted from the signed authentication transcript.
			p = p[:remaining]
		}
	}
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
	if w.active && w.data.Len()+len(p) > 1<<20 {
		return 0, wire.ErrLimit
	}
	n, err := w.Writer.Write(p)
	if w.active && n > 0 {
		w.data.Write(p[:n])
	}
	return n, err
}

// Transport is an established connection: the socket, the authenticated
// global ID and the negotiated features. It also holds the frame reader and
// writer in the selected mode, which a Session created by New uses; they are
// not part of the exported API. Its owner closes Conn.
type Transport struct {
	Conn          net.Conn
	reader        *transport.Reader
	writer        *transport.Writer
	GlobalID      uint64
	peerSupported uint64
	Features      uint64 // Intersection of local and peer Messenger feature sets.
	// Resume is the stateful Messenger identity of a fresh MDS/CephFS
	// connection: what a later SESSION_RECONNECT must present.
	Resume ResumeState
	// PeerSequence is the peer's last received message sequence reported by
	// SESSION_RECONNECT_OK on a resumed transport.
	PeerSequence uint64
	// Compression is the negotiated onwire method (CompressionNone when
	// none). The frame reader and writer already carry it; this is for
	// observation.
	Compression Compression
}

// PeerSupported returns the peer's full Messenger mask from identification.
// Features holds only the negotiated intersection. A stateful resume
// retains the original mask because SESSION_RECONNECT_OK carries none.
func (t *Transport) PeerSupported() uint64 { return t.peerSupported }

// Compression is a msgr2.1 onwire compression method, numbered as Ceph's
// Compressor::CompressionAlgorithm (src/compressor/Compressor.h): the id a
// client lists in CompressionRequest and the server echoes in
// CompressionDone. Only CompressionSnappy and CompressionZstd have a codec
// here and are ever negotiated.
type Compression uint32

// The compression IDs include methods that can be identified on the wire
// even when they cannot be negotiated by this implementation.
const (
	// CompressionNone denotes uncompressed frames.
	CompressionNone = Compression(0)
	// CompressionSnappy denotes Snappy compression.
	CompressionSnappy = Compression(1)
	// CompressionZlib denotes Zlib compression.
	CompressionZlib = Compression(2)
	// CompressionZstd denotes Zstd compression.
	CompressionZstd = Compression(3)
	// CompressionLZ4 denotes LZ4 compression.
	CompressionLZ4 = Compression(4)
	// CompressionBrotli denotes Brotli compression.
	CompressionBrotli = Compression(5)
)

func init() {
	framelink.Install(func(t any) (*transport.Reader, *transport.Writer) {
		tr := t.(*Transport)
		return tr.reader, tr.writer
	})
}

// ResumeState identifies a stateful Messenger session for SESSION_RECONNECT
// (pinned msg/async/frames_v2.h ReconnectFrame; ProtocolV2.cc send_reconnect,
// handle_reconnect). The server finds the existing connection by Addresses,
// which must be exactly the original ClientIdent address vector (same nonce).
type ResumeState struct {
	Addresses                  []ceph.Address
	ClientCookie, ServerCookie uint64
	GlobalSeq, ConnectSeq      uint64
	// InSeq is the last message sequence this side received; Features and
	// GlobalID are the original session's and cannot change on resume.
	InSeq, Features, GlobalID uint64
	// instance is the client instance that identified the session. Every
	// resume attempt takes its global sequence from it, as fresh
	// identifications of the same instance do.
	instance      *Instance
	peerSupported uint64
}

// ErrSessionReset reports a SESSION_RESET answer to SESSION_RECONNECT: the
// server holds no resumable session, so message continuity is lost.
var ErrSessionReset = errors.New("ceph messenger: peer reset the stateful session")

// Instance is one client Messenger instance's address identity: the nonzero
// address nonce every transport identified through it presents in
// ClientIdent, and the global sequence those identifications take. A native
// client has one Messenger, with one random nonce for its lifetime
// (src/msg/Messenger.cc create_client_messenger and get_random_nonce at the
// pinned tag), and each new connection takes the next value of that
// Messenger's global sequence (ProtocolV2::send_client_ident). A stateful
// resume attempt takes the next value of the same sequence
// (ProtocolV2::start_client_banner_exchange), and a SESSION_RETRY_GLOBAL
// answer raises it above the peer's value
// (ProtocolV2::handle_session_retry_global, AsyncMessenger::get_global_seq).
// A daemon replaces an existing connection from the same address only when
// the new connection's global sequence is not below the existing one's;
// otherwise it drops the new connection as stale
// (ProtocolV2::handle_existing_connection). The sequence here therefore
// increases across every fresh identification and resume attempt of the
// instance. Connections that ask for it (DialConfig.SharedAddress) also
// present one IP. An Instance is safe for concurrent use; its nonce never
// changes.
type Instance struct {
	nonce     uint32
	globalSeq atomic.Uint64

	addressMu sync.Mutex
	address   ceph.Address // set once by sharedAddress
}

// NewInstance samples a random nonzero nonce and a random starting global
// sequence with room to increase.
func NewInstance() (*Instance, error) {
	var random [12]byte
	instance := &Instance{}
	for instance.nonce == 0 {
		if _, err := rand.Read(random[:]); err != nil {
			return nil, err
		}
		instance.nonce = binary.LittleEndian.Uint32(random[:4])
	}
	instance.globalSeq.Store(binary.LittleEndian.Uint64(random[4:]) >> 2)
	return instance, nil
}

// Nonce is the instance's address nonce; zero for a nil instance.
func (i *Instance) Nonce() uint32 {
	if i == nil {
		return 0
	}
	return i.nonce
}

// Address is the one address that connections with DialConfig.SharedAddress
// present: msgr2, port 0 and the instance nonce. It is the zero Address for a
// nil instance and until the first of them selects it, and never changes after
// that. Connections without SharedAddress neither select nor report one.
func (i *Instance) Address() ceph.Address {
	if i == nil {
		return ceph.Address{}
	}
	i.addressMu.Lock()
	defer i.addressMu.Unlock()
	return i.address
}

// connectionAddress is the address a peer's HELLO reports for this side, as
// an unbound messenger presents it: msgr2, port 0 and the instance nonce.
func (i *Instance) connectionAddress(reported ceph.Address) ceph.Address {
	reported.Type, reported.Nonce = 2, i.nonce
	if reported.Endpoint.IsValid() {
		reported.Endpoint = netip.AddrPortFrom(reported.Endpoint.Addr(), 0)
	}
	return reported
}

// sharedAddress returns the instance's one address. The first call with a
// usable IP selects it, as AsyncMessenger::learned_addr does at the pinned
// tag, and later calls ignore what their peer reports, another address family
// included. Native also keeps a blank first report for good. This refuses it
// and selects nothing, so that one broken report cannot leave the client
// without an IP for its lifetime. A stock daemon reports the socket's peer.
func (i *Instance) sharedAddress(reported ceph.Address) (ceph.Address, error) {
	i.addressMu.Lock()
	defer i.addressMu.Unlock()
	if !i.address.Endpoint.IsValid() {
		if ip := reported.Endpoint.Addr(); !ip.IsValid() || ip.Unmap().IsUnspecified() {
			return ceph.Address{}, errNoClientAddress
		}
		i.address = i.connectionAddress(reported)
	}
	return i.address, nil
}

// errNoClientAddress reports a HELLO without an IP address for this side
// while the instance has no address yet.
var errNoClientAddress = errors.New("ceph messenger: peer reported no IP address for this client")

// errGlobalSeqExhausted reports an instance global sequence at its maximum.
var errGlobalSeqExhausted = errors.New("ceph messenger: client global sequence exhausted")

// nextGlobalSeq takes the instance's next global sequence, above floor as
// well: like the pinned AsyncMessenger::get_global_seq(old), it first raises
// the sequence to floor when floor is greater, then increments it.
func (i *Instance) nextGlobalSeq(floor uint64) (uint64, error) {
	for {
		current := i.globalSeq.Load()
		base := max(current, floor)
		if base == ^uint64(0) {
			return 0, errGlobalSeqExhausted
		}
		if i.globalSeq.CompareAndSwap(current, base+1) {
			return base + 1, nil
		}
	}
}

// SessionPolicy is the session a connecting side asks for in CLIENT_IDENT
// and the SERVER_IDENT answer it admits (src/msg/Policy.h and
// ProtocolV2::send_client_ident and handle_server_ident at the pinned tag).
type SessionPolicy uint8

const (
	// LossyClient is native Policy::lossy_client: CLIENT_IDENT carries flag
	// LOSSY and a zero cookie, and only a LOSSY SERVER_IDENT is admitted, as
	// every stateless_server policy answers.
	LossyClient SessionPolicy = iota
	// StatefulClient is a fresh connection toward a stateful_server: flags
	// 0 and a nonzero random cookie, admitted only by a SERVER_IDENT with
	// flags 0 and a nonzero server cookie. The Transport records the
	// session's ResumeState for a later SESSION_RECONNECT (DialConfig.Resume).
	StatefulClient
	// DefaultClient is native default Policy() (not lossy, reset check)
	// toward a server that answers it lossy: flags 0 and a nonzero cookie,
	// admitted only by a LOSSY SERVER_IDENT, after which the session is
	// lossy, as native handle_server_ident makes it.
	DefaultClient
)

// DialConfig is what a connecting side presents and admits on one
// connection.
type DialConfig struct {
	// Target is the peer's msgr2 address, sent in HELLO and CLIENT_IDENT;
	// SERVER_IDENT's address vector must contain it.
	Target ceph.Address
	// PeerType is the required HELLO entity type. A mismatch returns ErrPeerIdentity.
	PeerType uint8
	// PeerID, when set, requires this numeric name in SERVER_IDENT.
	// A mismatch returns ErrPeerIdentity.
	PeerID *uint64
	// Self is this side's HELLO entity type; zero is CLIENT (8).
	Self uint8
	// Name is the CLIENT_IDENT numeric name when non-nil;
	// otherwise it is the global ID authentication returned (AUTH_DONE), as
	// a native client names itself once authenticated.
	Name *uint64
	// Addresses is the CLIENT_IDENT address vector. Nil presents the
	// instance address: the address the peer's HELLO reports for this side,
	// with port 0 and the instance nonce.
	Addresses []ceph.Address
	// SharedAddress, with nil Addresses, presents one address on every
	// connection of Instance that sets it. The first of them to reach
	// CLIENT_IDENT selects it from its peer's HELLO, after authentication
	// and before anything of it is sent, and it stays even if that attempt
	// then fails. Until one is selected, a HELLO without an IP address ends
	// the attempt.
	SharedAddress bool
	// Supported and Required are the CLIENT_IDENT feature masks. Required
	// contains RequiredFeatures and lies within Supported; SERVER_IDENT must
	// support every required bit, and this side must support every bit the
	// peer requires.
	Supported, Required uint64
	// Policy selects the session semantics. Zero selects LossyClient.
	Policy SessionPolicy
	// Instance supplies the CLIENT_IDENT global sequence (its next value)
	// and the nonce of the instance address. Nil samples both for this
	// connection alone.
	Instance *Instance
	// Resume, when set, resumes that stateful session with
	// SESSION_RECONNECT instead of CLIENT_IDENT: the authenticated global ID
	// must be the session's, RETRY and RETRY_GLOBAL are answered within a
	// fixed bound, RESET returns ErrSessionReset and WAIT is terminal. Every
	// attempt advances the global sequence of the instance that identified
	// the session. Name, Addresses, SharedAddress, the masks, Policy and
	// Instance are then unused; the Transport reports the peer's last
	// received sequence (PeerSequence).
	Resume *ResumeState
	// Auth authenticates the connection in Mode, the one mode offered.
	Auth Authenticator
	Mode ConnectionMode
	// Compression lists the onwire methods offered to the peer in CRCMode,
	// in order of preference. Empty offers none. Dial rejects methods
	// without a codec even in SecureMode.
	Compression []Compression
	// Limit bounds logical segment bytes per frame during setup and
	// on the Transport. Zero selects wire.DefaultLimit (16 MiB).
	Limit uint32
	// Timeout bounds setup together with the context. Zero selects ten seconds.
	Timeout time.Duration
}

// Dial takes ownership of conn, closing it on failure, and runs the
// connecting msgr2.1 handshake under config: banner, HELLO, the
// authenticator's exchange in the requested mode, the transcript
// signatures, compression negotiation, then CLIENT_IDENT and SERVER_IDENT
// (or SESSION_RECONNECT). The context and Timeout govern only setup; a
// successful connection has its deadline cleared and its owner closes it.
//
// Dial returns a *ceph.AuthenticationError for AUTH_BAD_METHOD without
// trying a different method. It rejects AUTH_DONE if the selected mode
// differs from the requested mode. IDENT_MISSING_FEATURES during initial
// identification returns an error wrapping ceph.ErrFeatures. A HELLO role
// or configured SERVER_IDENT name mismatch wraps ErrPeerIdentity.
//
// An unexpected tag ends the handshake with an error matching
// message.ErrFrame, except that a different tag in place of AUTH_SIGNATURE
// fails transcript verification with ceph.ErrAuthentication.
func Dial(ctx context.Context, conn net.Conn, config DialConfig) (*Transport, error) {
	if state := config.Resume; state != nil && (len(state.Addresses) == 0 || state.ClientCookie == 0 || state.ServerCookie == 0 || state.GlobalID == 0 || state.instance == nil) {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: incomplete stateful resume state")
	}
	if config.Policy > DefaultClient || (config.Resume == nil && (config.Required&RequiredFeatures != RequiredFeatures || config.Required&^config.Supported != 0)) {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: invalid dial configuration")
	}
	if config.Timeout == 0 {
		config.Timeout = 10 * time.Second
	}
	config.Addresses = slices.Clone(config.Addresses)
	return dial(ctx, conn, config)
}

// dial is the single owner of conn during setup. It alone installs and
// removes the cancellation hook, sets and clears the socket deadline, closes
// the socket on failure and labels the failing stage. The phases below see only
// an io.ReadWriter and return no transport: a Transport is constructed once,
// here, after the final phase has succeeded and setup ownership has ended.
func dial(ctx context.Context, conn net.Conn, config DialConfig) (_ *Transport, err error) {
	target := config.Target
	if target.Endpoint.IsValid() {
		// Retain the target's wire family, including mapped IPv6. IPv6 scope
		// is carried by ScopeID rather than a Go address zone.
		target.Endpoint = netip.AddrPortFrom(target.Endpoint.Addr().WithZone(""), target.Endpoint.Port())
	}
	stage := "banner"
	cancelDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(cancelDone)
		_ = conn.Close()
	})
	stopped := false
	defer func() {
		// A completed refusal must not become a retryable timeout while Close
		// finishes its cleanup. Network errors still map to a context that ends
		// during cleanup, including a socket deadline preceding its timer.
		preserveFailure := err != nil && ctx.Err() == nil && !setupTransportError(err, true)
		if !stopped && !stop() {
			// A repeated Conn.Close need not wait for another Close's cleanup.
			// Keep cancellation-owned cleanup within this handshake's lifetime.
			<-cancelDone
		}
		if err != nil {
			_ = conn.Close()
		}
		if ctx.Err() != nil && !preserveFailure {
			err = ctx.Err()
			_ = conn.Close()
		}
		if err != nil {
			err = fmt.Errorf("ceph messenger %s: %w", stage, err)
		}
	}()
	if config.Mode != SecureMode && config.Mode != CRCMode {
		return nil, errors.New("ceph messenger: invalid connection mode")
	}
	if err = checkCompression(config.Compression); err != nil {
		return nil, err
	}
	deadline := time.Now().Add(config.Timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err = conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	channel, err := authenticateChannel(conn, &stage, channelConfig{target: target, peer: config.PeerType, auth: config.Auth, mode: config.Mode, limit: config.Limit, self: config.Self, methods: config.Compression})
	if err != nil {
		return nil, err
	}
	var admitted admission
	if config.Resume != nil {
		admitted, err = channel.resume(&stage, *config.Resume)
	} else {
		admitted, err = channel.identify(&stage, target, config)
	}
	if err != nil {
		return nil, err
	}
	// Publication: end cancellation ownership, then clear the setup deadline.
	// Either failure still closes conn through the deferred cleanup above.
	stopped = stop()
	if !stopped || ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err = conn.SetDeadline(time.Time{}); err != nil {
		return nil, err
	}
	return &Transport{
		Conn: conn, reader: channel.r, writer: channel.w, GlobalID: channel.globalID,
		Features: admitted.features, peerSupported: admitted.peerSupported, Resume: admitted.resume, PeerSequence: admitted.peerSequence,
		Compression: Compression(channel.compression),
	}, nil
}

// authenticatedChannel is the success boundary of the authenticated-channel
// phase: authentication completed with AUTH_DONE in the requested mode, both transcript
// signatures verified, the selected frame mode installed and compression
// negotiated. It holds no socket ownership; its owner is dial.
type authenticatedChannel struct {
	r *transport.Reader
	w *transport.Writer
	// globalID is the authenticated global ID from AUTH_DONE. localAddr is this client's
	// address as reported by the peer's HELLO.
	globalID    uint64
	localAddr   ceph.Address
	compression transport.CompressionAlgorithm
}

func (c *authenticatedChannel) write(tag transport.Tag, p []byte) error {
	return c.w.Write(transport.Frame{Tag: tag, Segments: [][]byte{p}})
}

// admission is what identification or resume adds to an authenticated
// channel. It is not a transport; only dial publishes one.
type admission struct {
	features, peerSupported uint64
	resume                  ResumeState
	peerSequence            uint64
}

type channelConfig struct {
	target     ceph.Address
	self, peer uint8
	auth       Authenticator
	mode       ConnectionMode
	limit      uint32
	methods    []Compression
}

// authenticateChannel runs banner, HELLO, the authenticator's exchange, transcript
// authentication, frame-mode transition and compression negotiation. Every
// frame from the banner through AUTH_DONE is recorded, within 1 MiB per
// direction, for the AUTH_SIGNATURE exchange. On failure the channel is
// discarded and its owner closes the socket.
func authenticateChannel(conn io.ReadWriter, stage *string, cfg channelConfig) (*authenticatedChannel, error) {
	rx := &recordingReader{Reader: conn, active: true}
	tx := &recordingWriter{Writer: conn, active: true}
	c := &authenticatedChannel{r: transport.NewReader(rx, cfg.limit), w: transport.NewWriter(tx, cfg.limit)}
	local := transport.Banner{Supported: transport.Revision1 | transport.Compression, Required: transport.Revision1}
	if err := transport.WriteFull(tx, local.Encode()); err != nil {
		return nil, err
	}
	peer, err := transport.ReadBanner(rx, local)
	if err != nil {
		return nil, err
	}
	*stage = "hello"
	if cfg.self == 0 {
		cfg.self = uint8(ceph.EntityTypeClient)
	}
	if c.localAddr, err = c.exchangeHello(cfg); err != nil {
		return nil, err
	}
	*stage = "authentication"
	sessionKey, secret, err := c.exchangeAuth(tx, cfg.auth, cfg.mode)
	if err != nil {
		return nil, err
	}
	*stage = "signature"
	if err := c.verifyTranscripts(rx, tx, sessionKey, secret, cfg.mode); err != nil {
		return nil, err
	}
	if peer.Supported&transport.Compression != 0 {
		*stage = "compression negotiation"
		if c.compression, err = c.negotiateCompression(cfg.mode, cfg.methods); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// exchangeHello sends this identity's entity type and returns its address as
// reported by the peer.
func (c *authenticatedChannel) exchangeHello(cfg channelConfig) (ceph.Address, error) {
	hello := wire.Encoder{}
	hello.U8(cfg.self)
	codec.EncodeAddress(&hello, cfg.target)
	if err := c.write(transport.Hello, hello.Data); err != nil {
		return ceph.Address{}, err
	}
	f, err := c.r.Read()
	if err != nil {
		return ceph.Address{}, err
	}
	if f.Tag != transport.Hello || len(f.Segments) != 1 {
		return ceph.Address{}, message.ErrFrame
	}
	hd := wire.NewDecoder(f.Segments[0])
	peerRole := hd.U8()
	myAddr := codec.DecodeAddress(hd)
	if err = hd.Done(); err != nil {
		return ceph.Address{}, fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	if peerRole != cfg.peer {
		return ceph.Address{}, fmt.Errorf("%w: unexpected peer role", ErrPeerIdentity)
	}
	return myAddr, nil
}

// exchangeAuth offers exactly the authenticator's method and one connection
// mode, follows at most eight server replies and completes only on AUTH_DONE
// selecting that mode. Secure mode additionally requires a 40-byte connection
// secret.
func (c *authenticatedChannel) exchangeAuth(tx *recordingWriter, auth Authenticator, mode ConnectionMode) (SessionKey, []byte, error) {
	payload, err := auth.Initial()
	if err != nil {
		return nil, nil, err
	}
	authReq := wire.Encoder{}
	authReq.U32(auth.Method())
	authReq.U32(1)
	authReq.U32(uint32(mode))
	authReq.Bytes(payload)
	writeAuth := func(tag transport.Tag, payload []byte) error {
		before := tx.data.Len()
		err := c.write(tag, payload)
		if observer, ok := auth.(authWriteObserver); ok {
			observer.AuthWriteObserved(tag, tx.data.Len()-before, err == nil)
		}
		return err
	}
	if err = writeAuth(transport.AuthRequest, authReq.Data); err != nil {
		return nil, nil, err
	}
	for round := 0; round < 8; round++ {
		f, err := c.r.Read()
		if err != nil {
			return nil, nil, err
		}
		if len(f.Segments) != 1 {
			return nil, nil, message.ErrFrame
		}
		d := wire.NewDecoder(f.Segments[0])
		switch f.Tag {
		case transport.AuthReplyMore:
			payload = d.Bytes()
			if err = d.Done(); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
			reply, err := auth.More(payload)
			if err != nil {
				return nil, nil, authPayloadError(err)
			}
			e := wire.Encoder{}
			e.Bytes(reply)
			if err = writeAuth(transport.AuthRequestMore, e.Data); err != nil {
				return nil, nil, err
			}
		case transport.AuthBadMethod:
			method, code := d.U32(), int32(d.U32())
			readIDs := func() []uint32 {
				ids := make([]uint32, d.Count(4, 32))
				for i := range ids {
					ids[i] = d.U32()
				}
				return ids
			}
			methods, modes := readIDs(), readIDs()
			if err := d.Done(); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
			return nil, nil, &ceph.AuthenticationError{Method: method, Code: code, AllowedMethods: methods, AllowedModes: modes}
		case transport.AuthDone:
			globalID := d.U64()
			selectedMode := d.U32()
			payload = d.Bytes()
			if err = d.Done(); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
			if selectedMode != uint32(mode) {
				return nil, nil, fmt.Errorf("ceph messenger: server selected connection mode %d, requested %d", selectedMode, mode)
			}
			sessionKey, secret, err := auth.Done(globalID, payload, mode == SecureMode)
			if err != nil {
				return nil, nil, authPayloadError(err)
			}
			if sessionKey == nil || mode == SecureMode && len(secret) < 40 {
				return nil, nil, errors.New("ceph messenger: incomplete authentication")
			}
			c.globalID = globalID
			return sessionKey, secret, nil
		default:
			return nil, nil, fmt.Errorf("%w: tag %d during authentication", message.ErrFrame, f.Tag)
		}
	}
	return nil, nil, errors.New("ceph messenger: incomplete authentication")
}

// verifyTranscripts installs the selected frame mode, then exchanges and
// checks AUTH_SIGNATURE over the exact recorded transcripts. CRC keeps the
// plaintext frame codec, but still authenticates both transcripts using the
// session key before admitting a session.
func (c *authenticatedChannel) verifyTranscripts(rx *recordingReader, tx *recordingWriter, sessionKey SessionKey, secret []byte, mode ConnectionMode) error {
	if mode == SecureMode {
		if err := c.r.EnableSecure(secret[:16], secret[16:28]); err != nil {
			return err
		}
		if err := c.w.EnableSecure(secret[:16], secret[28:40]); err != nil {
			return err
		}
	}
	sig := sessionKey.Signature(rx.data.Bytes())
	expectedSig := sessionKey.Signature(tx.data.Bytes())
	rx.active, tx.active = false, false
	if err := c.write(transport.AuthSignature, sig); err != nil {
		return err
	}
	f, err := c.r.Read()
	if err != nil {
		return err
	}
	if f.Tag != transport.AuthSignature || len(f.Segments) != 1 || !hmac.Equal(expectedSig, f.Segments[0]) {
		return transport.ErrAuthentication
	}
	rx.data = bytes.Buffer{}
	tx.data = bytes.Buffer{}
	return nil
}

// checkCompression refuses a configured method that has no codec here.
func checkCompression(methods []Compression) error {
	for _, method := range methods {
		if !transport.CompressionSupported(transport.CompressionAlgorithm(method)) {
			return fmt.Errorf("ceph messenger: compression method %d is not implemented", method)
		}
	}
	return nil
}

// negotiateCompression offers methods, only on CRC-mode connections for
// now; the secure frame path is not yet wired for it. CompressionRequest
// carries is_compress (1 byte) then a u32 count and u32 method ids.
func (c *authenticatedChannel) negotiateCompression(mode ConnectionMode, methods []Compression) (transport.CompressionAlgorithm, error) {
	offer := mode == CRCMode && len(methods) > 0
	e := wire.Encoder{}
	if offer {
		e.U8(1)
		e.U32(uint32(len(methods)))
		for _, method := range methods {
			e.U32(uint32(method))
		}
	} else {
		e.U8(0)
		e.U32(0)
	}
	if err := c.write(transport.CompressionRequest, e.Data); err != nil {
		return transport.CompAlgNone, err
	}
	f, err := c.r.Read()
	if err != nil {
		return transport.CompAlgNone, err
	}
	if f.Tag != transport.CompressionDone || len(f.Segments) != 1 {
		return transport.CompAlgNone, message.ErrFrame
	}
	d := wire.NewDecoder(f.Segments[0])
	enabled := d.Bool()
	method := transport.CompressionAlgorithm(d.U32())
	if err = d.Done(); err != nil {
		return transport.CompAlgNone, fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	if !enabled {
		return transport.CompAlgNone, nil
	}
	if !offer || !slices.Contains(methods, Compression(method)) {
		return transport.CompAlgNone, fmt.Errorf("ceph messenger: server selected unsupported compression method %d", method)
	}
	if err = c.r.EnableCompression(method); err != nil {
		return transport.CompAlgNone, err
	}
	if err = c.w.EnableCompression(method); err != nil {
		return transport.CompAlgNone, err
	}
	return method, nil
}

// resume presents the original stateful identity with SESSION_RECONNECT. The
// authenticated identity must be the original session's.
func (c *authenticatedChannel) resume(stage *string, state ResumeState) (admission, error) {
	*stage = "session reconnect"
	if c.globalID != state.GlobalID {
		return admission{}, fmt.Errorf("%w: resumed session authenticated a different identity", transport.ErrAuthentication)
	}
	resumed, peerSequence, err := reconnect(c.r, c.write, state)
	if err != nil {
		return admission{}, err
	}
	return admission{features: state.Features, peerSupported: state.peerSupported, resume: resumed, peerSequence: peerSequence}, nil
}

// identify performs fresh ClientIdent/ServerIdent identification with the
// configured identity, feature masks and session policy.
func (c *authenticatedChannel) identify(stage *string, target ceph.Address, config DialConfig) (admission, error) {
	*stage = "session identification"
	instance := config.Instance
	if instance == nil {
		var err error
		instance, err = NewInstance()
		if err != nil {
			return admission{}, err
		}
	}
	// Every transport of the instance presents its one nonce and a global
	// sequence above each earlier identification's and resume attempt's.
	globalSeq, err := instance.nextGlobalSeq(0)
	if err != nil {
		return admission{}, err
	}
	presented, name := config.Addresses, c.globalID
	if presented == nil {
		address := instance.connectionAddress(c.localAddr)
		if config.SharedAddress {
			if address, err = instance.sharedAddress(c.localAddr); err != nil {
				return admission{}, err
			}
		}
		presented = []ceph.Address{address}
	}
	if config.Name != nil {
		name = *config.Name
	}
	supportedFeatures, requiredFeatures := config.Supported, config.Required
	flags, cookie := sessionFlagLossy, uint64(0)
	if config.Policy == DefaultClient || config.Policy == StatefulClient {
		cookie, err = newCookie()
		if err != nil {
			return admission{}, err
		}
		flags = 0
	}
	ident := clientIdentification{addresses: presented, target: target, name: name, globalSeq: globalSeq, supported: supportedFeatures, required: requiredFeatures, flags: flags, cookie: cookie}
	if err := c.write(transport.ClientIdent, ident.payload()); err != nil {
		return admission{}, err
	}
	f, err := c.r.Read()
	if err != nil {
		return admission{}, err
	}
	if len(f.Segments) != 1 {
		return admission{}, message.ErrFrame
	}
	if f.Tag == transport.IdentMissingFeatures {
		d := wire.NewDecoder(f.Segments[0])
		missing := d.U64()
		if err := d.Done(); err != nil {
			return admission{}, fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		return admission{}, fmt.Errorf("%w: peer requires 0x%016x", ceph.ErrFeatures, missing)
	}
	if f.Tag != transport.ServerIdent {
		return admission{}, fmt.Errorf("%w: expected server ident, got %d", message.ErrFrame, f.Tag)
	}
	id, err := decodeServerIdentification(wire.NewDecoder(f.Segments[0]))
	if err != nil {
		return admission{}, err
	}
	return c.admitServer(id, ident, config, instance)
}

func (c *authenticatedChannel) admitServer(id serverIdentification, ident clientIdentification, config DialConfig, instance *Instance) (admission, error) {
	if !slices.Contains(id.addresses, ident.target) {
		return admission{}, fmt.Errorf("%w: server identification does not include target address", transport.ErrAuthentication)
	}
	if config.PeerID != nil && id.name != *config.PeerID {
		return admission{}, fmt.Errorf("%w: unexpected peer ID", ErrPeerIdentity)
	}
	if ident.required&^id.supported != 0 || id.required&^ident.supported != 0 {
		return admission{}, fmt.Errorf("%w: SERVER_IDENT local supported %#x required %#x, peer supported %#x required %#x",
			ceph.ErrFeatures, ident.supported, ident.required, id.supported, id.required)
	}
	// SERVER_IDENT is authoritative. A lossy session admits only a lossy
	// answer. A stateful one admits a single stateful transport, retaining
	// its identity for a later resume by the caller; any loss of the
	// transport itself is terminal.
	switch config.Policy {
	case DefaultClient:
		// A MGR's DaemonServer answers a MON lossy_client: the session is
		// lossy from here, as native handle_server_ident makes it.
		if id.flags != sessionFlagLossy {
			return admission{}, fmt.Errorf("%w: policy requires a lossy session, got flags %#x", ErrSessionPolicy, id.flags)
		}
	case StatefulClient:
		if id.flags != 0 || id.cookie == 0 {
			return admission{}, fmt.Errorf("%w: fresh session requires stateful flags 0 and a nonzero server cookie", ErrSessionPolicy)
		}
	default:
		if id.flags != sessionFlagLossy {
			return admission{}, fmt.Errorf("%w: unsupported session flags %#x", ErrSessionPolicy, id.flags)
		}
	}
	admitted := admission{features: id.supported & ident.supported, peerSupported: id.supported}
	if config.Policy == StatefulClient {
		admitted.resume = ResumeState{Addresses: slices.Clone(ident.addresses), ClientCookie: ident.cookie, ServerCookie: id.cookie, GlobalSeq: ident.globalSeq, Features: admitted.features, peerSupported: admitted.peerSupported, GlobalID: c.globalID, instance: instance}
	}
	return admitted, nil
}

// reconnect sends SESSION_RECONNECT with the instance's next global sequence
// and the next connect sequence and follows bounded RETRY/RETRY_GLOBAL
// answers. It returns the updated state and the peer's last received message
// sequence. The global sequence is the instance's, not the session's: a
// fresh identification after any resume attempt must still exceed it.
func reconnect(r *transport.Reader, write func(transport.Tag, []byte) error, state ResumeState) (ResumeState, uint64, error) {
	if state.instance == nil {
		return state, 0, errors.New("ceph messenger: stateful resume has no client instance")
	}
	if state.ConnectSeq == ^uint64(0) {
		return state, 0, errors.New("ceph messenger: stateful resume sequences exhausted")
	}
	// The floor keeps the session's own sequence increasing; the state's
	// sequence came from the instance, so it is already below the next one.
	globalSeq, err := state.instance.nextGlobalSeq(state.GlobalSeq)
	if err != nil {
		return state, 0, err
	}
	state.GlobalSeq = globalSeq
	state.ConnectSeq++
	for range 8 {
		rc := reconnectRequest{addresses: state.Addresses, clientCookie: state.ClientCookie, serverCookie: state.ServerCookie, globalSeq: state.GlobalSeq, connectSeq: state.ConnectSeq, messageSeq: state.InSeq}
		if err := write(transport.SessionReconnect, rc.payload()); err != nil {
			return state, 0, err
		}
		f, err := r.Read()
		if err != nil {
			return state, 0, err
		}
		if len(f.Segments) != 1 {
			return state, 0, message.ErrFrame
		}
		d := wire.NewDecoder(f.Segments[0])
		switch f.Tag {
		case transport.SessionReconnectOK, transport.SessionRetry, transport.SessionRetryGlobal, transport.SessionReset:
			reply, err := decodeReconnectAnswer(f.Tag, d, state.instance, false)
			if err != nil {
				return state, 0, err
			}
			switch f.Tag {
			case transport.SessionReconnectOK:
				return state, reply.sequence, nil
			case transport.SessionRetry:
				state.ConnectSeq = reply.sequence
			case transport.SessionRetryGlobal:
				state.GlobalSeq = reply.sequence
			}
		case transport.Wait:
			return state, 0, fmt.Errorf("%w: peer asked to wait during session resume", message.ErrFrame)
		default:
			return state, 0, fmt.Errorf("%w: tag %d during session resume", message.ErrFrame, f.Tag)
		}
	}
	return state, 0, errors.New("ceph messenger: stateful session resume retries exhausted")
}
