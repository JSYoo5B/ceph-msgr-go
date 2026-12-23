package messenger

import (
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// AcceptPolicy is the fixed policy of one accepting endpoint.
type AcceptPolicy struct {
	// Timeout bounds the handshake and defaults to ten seconds.
	Timeout time.Duration
	// Self is this endpoint's entity type (HELLO), ServerID its numeric
	// name (SERVER_IDENT gid), ServerEpoch the epoch of that name recorded
	// as LinkIdentity.NameEpoch, and Addresses the exact address vector a
	// CLIENT_IDENT target must belong to and SERVER_IDENT carries.
	Self                  uint8
	ServerID, ServerEpoch uint64
	Addresses             []ceph.Address
	// Peers maps each admitted peer entity type to the SERVER_IDENT feature
	// masks of its policy; every required mask must include MSG_ADDR2 and
	// lie within its supported mask.
	Peers map[uint8]AcceptPeerFeatures
	Mode  ConnectionMode
	// Compression maps an admitted peer entity type to the onwire methods
	// this endpoint accepts from it in CRCMode. The first method of the
	// peer's offer that is listed is selected. A type without an entry is
	// declined. Accept rejects configured methods without a codec.
	Compression map[uint8][]Compression
	// Verifier returns the authentication plugin of one connection from an
	// admitted peer type, in the acceptor's mode. Its Method is the one
	// method allowed; its refusals are answered with AUTH_BAD_METHOD
	// (AuthRefusal).
	Verifier func(peerType uint8, mode ConnectionMode) Verifier
	// HandshakeLimit bounds every frame before publication; MessageLimit
	// replaces it on the published transport.
	HandshakeLimit, MessageLimit uint32
	// GlobalSeq allocates the SERVER_IDENT global sequence once the peer is
	// admitted. It identifies the published connection. Zero signals exhaustion.
	GlobalSeq func() uint64
	// Authorize is the caller's admission decision on the authenticated and
	// identified peer. It runs on the handshake goroutine without locks; a
	// non-nil error refuses the peer. ctx ends with the handshake.
	Authorize func(context.Context, AcceptedPeer) error
	// CheckIdentity decides, after CLIENT_IDENT and before Authorize, what
	// the peer's HELLO type, authentication (AcceptedPeer.Auth) and
	// CLIENT_IDENT must agree on; it also runs on a SESSION_RECONNECT to a
	// lossless registry, whose Target and PeerID are then unset. A non-nil
	// error refuses the peer without a frame.
	CheckIdentity func(AcceptedPeer) error
	// Lossless, when set, holds the sessions of its peer type:
	// CLIENT_IDENT and SESSION_RECONNECT of that type are decided against
	// its existing sessions, as native handle_existing_connection and
	// handle_reconnect do, and an admitted connection is handed to its
	// session instead of being returned as a Transport. MoreLossless holds
	// the sessions of further peer types, each registry's PeerType distinct
	// (an MDS serves MDS peers and CLIENTs under two policies).
	Lossless     *Lossless
	MoreLossless []*Lossless
}

// AcceptPeerFeatures are the SERVER_IDENT supported and required masks sent
// to one admitted peer type.
type AcceptPeerFeatures struct{ Supported, Required uint64 }

// AcceptedPeer is what an accepted handshake established about its peer.
type AcceptedPeer struct {
	PeerType uint8
	// SeenAs is this endpoint's address as the peer's HELLO reported it.
	SeenAs ceph.Address
	Mode   ConnectionMode
	// Auth is what the Verifier authenticated.
	Auth PeerAuth
	// Addresses, Target, PeerID, PeerGlobalSeq, PeerSupported,
	// PeerRequired, PeerFlags and PeerCookie are the CLIENT_IDENT fields.
	Addresses                   []ceph.Address
	Target                      ceph.Address
	PeerID, PeerGlobalSeq       uint64
	PeerSupported, PeerRequired uint64
	PeerFlags, PeerCookie       uint64
	// ServerGlobalSeq is the SERVER_IDENT global sequence; Features the
	// negotiated intersection of PeerSupported and the policy's Supported.
	ServerGlobalSeq uint64
	Features        uint64
	// Verifier is the plugin that authenticated the peer, kept for a
	// session that continues its exchange (a MON's in-session CephX).
	Verifier Verifier
	// Compression is the onwire method selected for this connection.
	Compression Compression
	// Link is the session that took the connection through Lossless or
	// MoreLossless. Published reports that the connection created it.
	Link      *Link
	Published bool
}

// AcceptStage names the handshake step an accepted connection stopped in.
type AcceptStage string

const (
	// AcceptBanner identifies the banner stage of the handshake.
	AcceptBanner AcceptStage = "banner"
	// AcceptHello identifies the hello stage of the handshake.
	AcceptHello AcceptStage = "hello"
	// AcceptAuthentication identifies the authentication stage of the handshake.
	AcceptAuthentication AcceptStage = "authentication"
	// AcceptSignature identifies the signature stage of the handshake.
	AcceptSignature AcceptStage = "signature"
	// AcceptCompression identifies the compression negotiation stage of the handshake.
	AcceptCompression AcceptStage = "compression negotiation"
	// AcceptIdentification identifies the session identification stage of the handshake.
	AcceptIdentification AcceptStage = "session identification"
	// AcceptAuthorization identifies the authorization stage of the handshake.
	AcceptAuthorization AcceptStage = "authorization"
)

// AcceptError is the single terminal cause of a refused or failed accepted
// handshake. Refused reports a deliberate refusal of this acceptor (a
// refusal frame or an identity, feature or authorization check), as opposed
// to a transport failure, timeout or malformed peer input.
type AcceptError struct {
	Stage   AcceptStage
	Refused bool
	Err     error
}

func (e *AcceptError) Error() string {
	kind := "failed"
	if e.Refused {
		kind = "refused"
	}
	return fmt.Sprintf("ceph messenger accept %s %s: %v", e.Stage, kind, e.Err)
}
func (e *AcceptError) Unwrap() error { return e.Err }

// ErrPeerIdentity reports an unexpected peer identity. Dial checks the
// HELLO role and, when requested, the SERVER_IDENT numeric name. Accept
// checks that HELLO, authentication and CLIENT_IDENT agree on the admitted
// entity and that the peer addressed this endpoint.
var ErrPeerIdentity = errors.New("ceph messenger: unexpected peer identity")

// ErrModeRefused refuses a peer offering no connection mode this endpoint
// allows, or another authentication method than its Verifier's.
var ErrModeRefused = errors.New("ceph messenger: no acceptable authentication method or connection mode")

const errnoEOPNOTSUPP int32 = -95
const maxAcceptFrames = 8

// Accept takes ownership of conn, closing it on failure, and runs the
// accepting handshake under policy. ctx and policy.Timeout govern only the
// handshake; a published transport has its deadline cleared and its owner
// closes it. Failures are *AcceptError, returned with the peer fields
// established before the failure (for a refusal record; never a session).
// When a registry in Lossless or MoreLossless accepts the peer type and
// takes ownership of the connection, Accept returns a nil transport, the
// peer with AcceptedPeer.Link set and a nil error.
func Accept(ctx context.Context, conn net.Conn, policy AcceptPolicy) (_ *Transport, _ AcceptedPeer, err error) {
	stage := AcceptBanner
	refused := false
	if policy.Timeout == 0 {
		policy.Timeout = 10 * time.Second
	}
	ctx, cancelHandshake := context.WithTimeout(ctx, policy.Timeout)
	defer cancelHandshake()
	cancelDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(cancelDone)
		_ = conn.Close()
	})
	stopped := false
	defer func() {
		if !stopped && !stop() {
			<-cancelDone
		}
		if err != nil {
			_ = conn.Close()
			if ctx.Err() != nil && !refused {
				err = ctx.Err()
			}
			var accept *AcceptError
			if !errors.As(err, &accept) {
				err = &AcceptError{Stage: stage, Refused: refused, Err: err}
			}
		}
	}()
	if policy.Mode != SecureMode && policy.Mode != CRCMode {
		return nil, AcceptedPeer{}, errors.New("ceph messenger: invalid connection mode")
	}
	for _, masks := range policy.Peers {
		if masks.Required&RequiredFeatures != RequiredFeatures || masks.Required&^masks.Supported != 0 {
			return nil, AcceptedPeer{}, errors.New("ceph messenger: invalid accept policy feature mask")
		}
	}
	for _, methods := range policy.Compression {
		if err = checkCompression(methods); err != nil {
			return nil, AcceptedPeer{}, err
		}
	}
	if len(policy.Peers) == 0 || len(policy.Addresses) == 0 || policy.Verifier == nil || policy.CheckIdentity == nil || policy.GlobalSeq == nil || policy.Authorize == nil {
		return nil, AcceptedPeer{}, errors.New("ceph messenger: incomplete accept policy")
	}
	deadline, _ := ctx.Deadline()
	if err = conn.SetDeadline(deadline); err != nil {
		return nil, AcceptedPeer{}, err
	}
	a := &acceptor{policy: policy, rx: &recordingReader{Reader: conn, active: true}}
	a.tx = &recordingWriter{Writer: conn, active: true}
	a.r, a.w = transport.NewReader(a.rx, policy.HandshakeLimit), transport.NewWriter(a.tx, policy.HandshakeLimit)
	a.peer.Mode = policy.Mode
	if tcp, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
		endpoint := tcp.AddrPort()
		a.socketPeer = ceph.Address{Type: 2, Endpoint: netip.AddrPortFrom(endpoint.Addr().Unmap(), endpoint.Port())}
	}
	defer func() {
		// Release an unfinished claim. An existing link retains the new
		// identity in case the peer received SERVER_IDENT.
		if err != nil && a.claim != nil {
			a.claim.abort(err)
		}
	}()
	if err = a.run(ctx, &stage, &refused); err != nil {
		return nil, a.peer, err
	}
	stopped = stop()
	if !stopped || ctx.Err() != nil {
		return nil, AcceptedPeer{}, ctx.Err()
	}
	if err = conn.SetDeadline(time.Time{}); err != nil {
		return nil, AcceptedPeer{}, err
	}
	a.r.SetLimit(policy.MessageLimit)
	a.w.SetLimit(policy.MessageLimit)
	t := &Transport{Conn: conn, reader: a.r, writer: a.w, GlobalID: a.peer.Auth.GlobalID, Features: a.peer.Features, Compression: a.peer.Compression}
	if a.claim != nil {
		claim := a.claim
		a.claim = nil
		a.peer.Link, a.peer.Published = claim.link, claim.fresh
		if !claim.complete(t) {
			// The session closed while this connection was completing it.
			_ = conn.Close()
			return nil, a.peer, &AcceptError{Stage: AcceptIdentification, Err: ErrClosed}
		}
		return nil, a.peer, nil
	}
	return t, a.peer, nil
}

type acceptor struct {
	policy     AcceptPolicy
	masks      AcceptPeerFeatures // the admitted peer type's
	rx         *recordingReader
	tx         *recordingWriter
	r          *transport.Reader
	w          *transport.Writer
	socketPeer ceph.Address
	peer       AcceptedPeer
	compress   bool
	verifier   Verifier
	// claim is the lossless session this connection is establishing or
	// resuming, held from the decision until it is completed or aborted.
	claim *linkClaim
}

func (a *acceptor) write(tag transport.Tag, p []byte) error {
	return a.w.Write(transport.Frame{Tag: tag, Segments: [][]byte{p}})
}

// read returns the next single-segment control frame.
func (a *acceptor) read() (transport.Frame, error) {
	f, err := a.r.Read()
	if err != nil {
		return f, err
	}
	if len(f.Segments) != 1 {
		return f, message.ErrFrame
	}
	return f, nil
}

// awaitClose follows a refusal frame: native keeps reading after writing
// it, and the stock peer closes. Whatever ends the wait, the refusal is the
// connection's terminal cause.
func (a *acceptor) awaitClose(refusal error) error {
	_, _ = a.r.Read()
	return refusal
}

func (a *acceptor) run(ctx context.Context, stage *AcceptStage, refused *bool) error {
	local := transport.Banner{Supported: transport.Revision1 | transport.Compression, Required: transport.Revision1}
	if err := transport.WriteFull(a.tx, local.Encode()); err != nil {
		return err
	}
	banner, err := transport.ReadBanner(a.rx, local)
	if err != nil {
		return err
	}
	a.compress = banner.Supported&transport.Compression != 0
	*stage = AcceptHello
	if err := a.write(transport.Hello, a.helloPayload()); err != nil {
		return err
	}
	f, err := a.read()
	if err != nil {
		return err
	}
	if f.Tag != transport.Hello {
		return fmt.Errorf("%w: expected hello, got tag %d", message.ErrFrame, f.Tag)
	}
	d := wire.NewDecoder(f.Segments[0])
	a.peer.PeerType = d.U8()
	a.peer.SeenAs = codec.DecodeAddress(d)
	if err := d.Done(); err != nil {
		return fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	masks, admitted := a.policy.Peers[a.peer.PeerType]
	if !admitted {
		*refused = true
		return fmt.Errorf("%w: peer entity type %d is not admitted", ErrPeerIdentity, a.peer.PeerType)
	}
	a.masks = masks
	*stage = AcceptAuthentication
	if err := a.authenticate(refused); err != nil {
		return err
	}
	*stage = AcceptSignature
	if err := a.verifyTranscripts(); err != nil {
		return err
	}
	if a.compress {
		*stage = AcceptCompression
		if err := a.negotiateCompression(); err != nil {
			return err
		}
	}
	*stage = AcceptIdentification
	if err := a.identify(refused); err != nil {
		return err
	}
	if a.claim != nil {
		// A resumed lossless session: no new session, no authorization.
		return a.write(transport.SessionReconnectOK, u64Payload(a.claim.inSeq))
	}
	lossless := a.lossless()
	if lossless && (a.peer.PeerFlags&sessionFlagLossy != 0 || a.peer.PeerCookie == 0) {
		*refused = true
		return fmt.Errorf("%w: a lossless peer identifies with flags 0 and a nonzero cookie", ErrSessionPolicy)
	}
	*stage = AcceptAuthorization
	if err := a.policy.Authorize(ctx, a.peer); err != nil {
		// A hook that ended with the handshake decided nothing.
		*refused = ctx.Err() == nil
		return err
	}
	*stage = AcceptIdentification
	if !lossless {
		a.peer.ServerGlobalSeq = a.policy.GlobalSeq()
		if a.peer.ServerGlobalSeq == 0 {
			return errGlobalSeqExhausted
		}
		return a.write(transport.ServerIdent, a.serverIdentPayload())
	}
	claim, answer, err := a.registry().clientIdent(a.peer, a.policy.ServerID, a.policy.ServerEpoch)
	if err != nil {
		*refused = refusedByLink(err)
		return err
	}
	if claim == nil {
		// The existing session wins the connection race.
		*refused = true
		if err := a.write(answer.tag, answer.payload); err != nil {
			return err
		}
		return a.awaitClose(ErrLosslessRace)
	}
	a.claim = claim
	a.peer.ServerGlobalSeq = claim.globalSeq
	return a.write(transport.ServerIdent, a.serverIdentPayload())
}

// lossless reports whether the admitted peer type has lossless sessions.
func (a *acceptor) lossless() bool { return a.registry() != nil }

// registry is the lossless registry of the admitted peer type, or nil.
func (a *acceptor) registry() *Lossless {
	if r := a.policy.Lossless; r != nil && a.peer.PeerType == r.config.PeerType {
		return r
	}
	for _, r := range a.policy.MoreLossless {
		if r != nil && a.peer.PeerType == r.config.PeerType {
			return r
		}
	}
	return nil
}

func u64Payload(v uint64) []byte {
	e := wire.Encoder{}
	e.U64(v)
	return e.Data
}

// The payload encoders below are the acceptor's control frames, compared
// with natively assembled frames in TestAcceptFramesMatchNativeAssembly.

// helloPayload is this entity type and the peer's socket address.
func (a *acceptor) helloPayload() []byte {
	e := wire.Encoder{}
	e.U8(a.policy.Self)
	codec.EncodeAddress(&e, a.socketPeer)
	return e.Data
}

func (a *acceptor) serverIdentPayload() []byte {
	e := wire.Encoder{}
	codec.EncodeAddresses(&e, a.policy.Addresses)
	e.U64(a.policy.ServerID)
	e.U64(a.peer.ServerGlobalSeq)
	e.U64(a.masks.Supported)
	e.U64(a.masks.Required)
	if a.claim != nil {
		// A lossless session: flags 0 and its new server cookie.
		e.U64(0)
		e.U64(a.claim.serverCookie)
		return e.Data
	}
	e.U64(sessionFlagLossy)
	e.U64(0) // a lossy server keeps no session cookie
	return e.Data
}

// badMethodPayload allows the verifier's method and the one allowed mode.
func (a *acceptor) badMethodPayload(method uint32, code int32) []byte {
	e := wire.Encoder{}
	e.U32(method)
	e.U32(uint32(code))
	e.U32(1)
	e.U32(a.verifier.Method())
	e.U32(1)
	e.U32(uint32(a.policy.Mode))
	return e.Data
}

func authReplyMorePayload(reply []byte) []byte {
	e := wire.Encoder{}
	e.Bytes(reply)
	return e.Data
}

func authDonePayload(globalID uint64, mode ConnectionMode, reply []byte) []byte {
	e := wire.Encoder{}
	e.U64(globalID)
	e.U32(uint32(mode))
	e.Bytes(reply)
	return e.Data
}

func identMissingFeaturesPayload(missing uint64) []byte {
	e := wire.Encoder{}
	e.U64(missing)
	return e.Data
}

// sessionResetPayload is a full reset.
func sessionResetPayload() []byte { return []byte{1} }

// compressionDonePayload names the selected method; CompressionNone declines.
func compressionDonePayload(method Compression) []byte {
	e := wire.Encoder{}
	if method == CompressionNone {
		e.U8(0)
	} else {
		e.U8(1)
	}
	e.U32(uint32(method))
	return e.Data
}

func (a *acceptor) badMethod(method uint32, code int32) error {
	return a.write(transport.AuthBadMethod, a.badMethodPayload(method, code))
}

// authenticate runs the verifier's exchange through AUTH_DONE.
func (a *acceptor) authenticate(refused *bool) error {
	a.verifier = a.policy.Verifier(a.peer.PeerType, a.policy.Mode)
	if a.verifier == nil {
		return errors.New("ceph messenger: no verifier for the peer type")
	}
	for round := 0; round < 2; round++ {
		f, err := a.read()
		if err != nil {
			return err
		}
		d := wire.NewDecoder(f.Segments[0])
		var payload []byte
		switch {
		case round == 0 && f.Tag == transport.AuthRequest:
			method := d.U32()
			n := d.Count(4, 32)
			modes := make([]uint32, 0, n)
			for i := 0; i < n; i++ {
				modes = append(modes, d.U32())
			}
			payload = d.Bytes()
			if err := d.Done(); err != nil {
				return fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
			if method != a.verifier.Method() || !slices.Contains(modes, uint32(a.policy.Mode)) {
				*refused = true
				if err := a.badMethod(method, errnoEOPNOTSUPP); err != nil {
					return err
				}
				return a.awaitClose(fmt.Errorf("%w: method %d, modes %v", ErrModeRefused, method, modes))
			}
		case round == 1 && f.Tag == transport.AuthRequestMore:
			payload = d.Bytes()
			if err := d.Done(); err != nil {
				return fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
		default:
			return fmt.Errorf("%w: tag %d during authentication", message.ErrFrame, f.Tag)
		}
		reply, done, err := a.verifier.Verify(payload)
		if err != nil {
			var refusal *AuthRefusal
			if !errors.As(err, &refusal) {
				return err
			}
			*refused = true
			if err := a.badMethod(a.verifier.Method(), refusal.Code); err != nil {
				return err
			}
			return a.awaitClose(refusal.Err)
		}
		if !done {
			if err := a.write(transport.AuthReplyMore, authReplyMorePayload(reply)); err != nil {
				return err
			}
			continue
		}
		peer := a.verifier.Peer()
		if err := a.write(transport.AuthDone, authDonePayload(peer.GlobalID, a.policy.Mode, reply)); err != nil {
			return err
		}
		a.peer.Auth, a.peer.Verifier = peer, a.verifier
		return nil
	}
	return fmt.Errorf("%w: authentication did not complete", message.ErrFrame)
}

// verifyTranscripts installs the selected mode in the accepting direction
// and exchanges AUTH_SIGNATURE.
func (a *acceptor) verifyTranscripts() error {
	key := a.verifier.SessionKey()
	if key == nil {
		return errors.New("ceph messenger: incomplete authentication")
	}
	if a.policy.Mode == SecureMode {
		secret := a.verifier.ConnectionSecret()
		if len(secret) < 40 {
			return errors.New("ceph messenger: incomplete connection secret")
		}
		if err := a.r.EnableSecure(secret[:16], secret[28:40]); err != nil {
			return err
		}
		if err := a.w.EnableSecure(secret[:16], secret[16:28]); err != nil {
			return err
		}
	}
	sig := key.Signature(a.rx.data.Bytes())
	expected := key.Signature(a.tx.data.Bytes())
	a.rx.active, a.tx.active = false, false
	a.rx.data.Reset()
	a.tx.data.Reset()
	if err := a.write(transport.AuthSignature, sig); err != nil {
		return err
	}
	f, err := a.read()
	if err != nil {
		return err
	}
	if f.Tag != transport.AuthSignature || !hmac.Equal(expected, f.Segments[0]) {
		return transport.ErrAuthentication
	}
	return nil
}

// negotiateCompression answers the peer's offer as native
// handle_compression_request does: the first offered method this endpoint
// accepts from the peer's type, or none. COMPRESSION_DONE itself is never
// compressed.
func (a *acceptor) negotiateCompression() error {
	f, err := a.read()
	if err != nil {
		return err
	}
	if f.Tag != transport.CompressionRequest {
		return fmt.Errorf("%w: expected compression request, got tag %d", message.ErrFrame, f.Tag)
	}
	d := wire.NewDecoder(f.Segments[0])
	enabled, selected := d.Bool(), CompressionNone
	accepted := a.policy.Compression[a.peer.PeerType]
	for range d.Count(4, 32) {
		method := Compression(d.U32())
		if selected == CompressionNone && slices.Contains(accepted, method) {
			selected = method
		}
	}
	if err := d.Done(); err != nil {
		return fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	if !enabled || a.policy.Mode != CRCMode {
		selected = CompressionNone
	}
	if err := a.write(transport.CompressionDone, compressionDonePayload(selected)); err != nil || selected == CompressionNone {
		return err
	}
	a.peer.Compression = selected
	if err := a.r.EnableCompression(transport.CompressionAlgorithm(selected)); err != nil {
		return err
	}
	return a.w.EnableCompression(transport.CompressionAlgorithm(selected), 0)
}

// identify reads CLIENT_IDENT, answering SESSION_RECONNECT with a full
// SESSION_RESET and a missing required feature with IDENT_MISSING_FEATURES,
// within maxAcceptFrames frames.
func (a *acceptor) identify(refused *bool) error {
	var refusal error
	for range maxAcceptFrames {
		f, err := a.read()
		if err != nil {
			if refusal != nil {
				return refusal
			}
			return err
		}
		if f.Tag == transport.SessionReconnect || f.Tag == transport.ClientIdent {
			// The peer continues after IDENT_MISSING_FEATURES: that refusal
			// no longer decides the outcome.
			refusal, *refused = nil, false
		}
		d := wire.NewDecoder(f.Segments[0])
		switch f.Tag {
		case transport.SessionReconnect:
			if a.lossless() {
				resumed, err := a.reconnectLossless(d, refused)
				if err != nil || resumed {
					return err
				}
				continue
			}
			if _, err := decodeReconnectRequest(d); err != nil {
				return err
			}
			if err := a.write(transport.SessionReset, sessionResetPayload()); err != nil {
				return err
			}
			continue
		case transport.ClientIdent:
		default:
			if refusal != nil {
				return refusal
			}
			return fmt.Errorf("%w: tag %d during identification", message.ErrFrame, f.Tag)
		}
		p := &a.peer
		p.Addresses = codec.DecodeAddresses(d)
		p.Target = codec.DecodeAddress(d)
		p.PeerID, p.PeerGlobalSeq = d.U64(), d.U64()
		p.PeerSupported, p.PeerRequired = d.U64(), d.U64()
		p.PeerFlags, p.PeerCookie = d.U64(), d.U64()
		if err := d.Done(); err != nil {
			return fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		if len(p.Addresses) == 0 || p.Addresses[0] == (ceph.Address{}) {
			return fmt.Errorf("%w: client identification has no address", message.ErrFrame)
		}
		if !slices.Contains(a.policy.Addresses, p.Target) {
			*refused = true
			return fmt.Errorf("%w: client identification targets %v, not this endpoint", ErrPeerIdentity, p.Target.Endpoint)
		}
		if missing := a.masks.Required &^ p.PeerSupported; missing != 0 {
			*refused = true
			refusal = fmt.Errorf("%w: peer lacks 0x%016x", ceph.ErrFeatures, missing)
			if err := a.write(transport.IdentMissingFeatures, identMissingFeaturesPayload(missing)); err != nil {
				return err
			}
			continue
		}
		if unsupported := p.PeerRequired &^ a.masks.Supported; unsupported != 0 {
			*refused = true
			return fmt.Errorf("%w: peer requires unsupported 0x%016x", ceph.ErrFeatures, unsupported)
		}
		if err := a.policy.CheckIdentity(*p); err != nil {
			*refused = true
			return err
		}
		p.Features = p.PeerSupported & a.masks.Supported
		return nil
	}
	if refusal != nil {
		return refusal
	}
	return fmt.Errorf("%w: identification did not complete", message.ErrFrame)
}
