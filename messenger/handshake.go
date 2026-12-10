// Package session coordinates authenticated msgr2.1 client connections and,
// for the MGR daemon role, accepted ones (accept.go).
package messenger

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"io"
	"net"
	"net/netip"
	"slices"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Transport and map encodings used by MON/MGR sessions. Do not substitute
// CEPH_FEATURES_ALL: that also promises unsupported OSD message codecs.
const Features uint64 = 1<<1 | 1<<2 | 1<<4 | 1<<5 | 1<<15 | 1<<23 | 1<<28 | 1<<42 | 1<<57 | 1<<59 | 1<<61
const RequiredFeatures uint64 = 1 << 59 // MSG_ADDR2
const sessionFlagLossy uint64 = 1       // CEPH_MSG_CONNECT_LOSSY

// Ceph MON admission requires these CRUSH-generation bits from every CLIENT,
// even clients that only issue commands. These bits satisfy MON admission
// only; they do not imply OSDMap subscriptions or CRUSH placement support.
// CRUSH_V2 (36) is required as soon as any rule uses indep or SET_*_TRIES
// steps, as every erasure-code rule does (OSDMap::get_features,
// CrushWrapper::is_v2_rule); see crushV2AdmissionFeature.
const monAdmissionFeatures uint64 = 1<<18 | 1<<25 | 1<<41 | 1<<48 | 1<<58 | crushV2AdmissionFeature

// crushV2AdmissionFeature is include/ceph_features.h CRUSH_V2. By explicit
// user policy (2026-10-17) it is the one CRUSH bit also advertised on OSD
// connections: MONs and OSDs refuse every client lacking it once the OSDMap
// holds an erasure-code rule, even for replicated-pool I/O. It is admission
// only; this client computes no CRUSH placement of any rule version.
const crushV2AdmissionFeature uint64 = 1 << 36

func featuresForRole(role uint8) uint64 {
	if role == 1 {
		// PGID64 is implemented by our 64-bit pool/PG wire codecs. MON map
		// acquisition negotiates that same format while delivering inner maps
		// as opaque bytes; it does not enable placement or map application.
		return Features | monAdmissionFeatures | 1<<9
	}
	if role == 4 {
		// Implemented OSD object-locator and PGID64 encodings. In particular,
		// omit CRUSH, upmap, resend-on-split and new OSD reply encoding bits,
		// except the CRUSH_V2 admission bit erasure-code rules require.
		return Features | 1<<8 | 1<<9 | crushV2AdmissionFeature
	}
	return Features
}

// ConnectionMode is the selected msgr2 wire mode. Only one mode is offered;
// authentication may not substitute a different mode.
type ConnectionMode uint32

const (
	CRCMode    ConnectionMode = 1
	SecureMode ConnectionMode = 2
)

type Authenticator interface {
	Initial() ([]byte, error)
	More([]byte) ([]byte, error)
	Done(uint64, []byte, bool) (cephx.Key, []byte, error)
}

// This optional internal seam reports only local protocol-write facts. A full
// write is not server acceptance. No frame bytes or errors reach the observer.
type authWriteObserver interface {
	AuthWriteObserved(transport.Tag, int, bool)
}
type MonAuth struct {
	Client *cephx.Client
	// ReplicatedPGV8 declares only HASHPSPOOL support to MON for the
	// explicitly selected client-wide OSD profile. It does not expand the
	// unconditional MON-only CRUSH admission exception or select OSD codecs.
	ReplicatedPGV8 bool
	// MDSMaps enables only the audited current MON MDS map encoding.
	MDSMaps bool
	// OSDCachePools opts into the fixed cache-pool capability on MON only.
	OSDCachePools bool
}

func (a MonAuth) replicatedPGV8MON() bool { return a.ReplicatedPGV8 }
func (a MonAuth) mdsMapsMON() bool        { return a.MDSMaps }
func (a MonAuth) osdCachePoolsMON() bool  { return a.OSDCachePools }

// entityType is this identity's HELLO entity type: CLIENT (8) for client.*
// and MGR (0x10) for a MGR daemon identity, which a MON then treats as that
// daemon's session (ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc HELLO).
func (a MonAuth) entityType() uint8 {
	if a.Client == nil {
		return 8
	}
	return uint8(a.Client.EntityType())
}

func (a MonAuth) Initial() ([]byte, error)      { return a.Client.Initial(), nil }
func (a MonAuth) More(p []byte) ([]byte, error) { return a.Client.Challenge(p) }
func (a MonAuth) Done(id uint64, p []byte, requireSecret bool) (cephx.Key, []byte, error) {
	return a.Client.Finish(id, p, requireSecret)
}

type ServiceAuth struct {
	Authorizer *cephx.Authorizer
	// ReplicatedPGV8 selects the fixed caller-targeted replicated PG profile
	// on OSD connections only. It never accepts an arbitrary feature mask or
	// changes authentication, Messenger security or MON/MGR feature policy.
	ReplicatedPGV8 bool
	// ReplicatedPGReplyV8 additionally selects the current OSD reply encoding.
	// It includes the replicated PG request profile, even when its older
	// selector is false, and applies only to OSD connections.
	ReplicatedPGReplyV8 bool
	// ReplicatedPGRequestV9 selects untraced MOSDOp v9/compat3 plus the fixed
	// reply-v8/base profile. Only OSD role 4 gains SERVER_SQUID; no trace SDK,
	// arbitrary feature mask or other service policy is enabled.
	ReplicatedPGRequestV9 bool
	// OSDCachePools applies only to OSD sessions, independently of wire profile.
	OSDCachePools bool
}

// Pinned Ceph 20.2.4 7f793731f1b39eb4f465e960113d2363c311b964:
// include/ceph_features.h OBJECTLOCATOR, PGID64, RESEND_ON_SPLIT (incarnation
// 2), OSDHASHPSPOOL and NEW_OSDOP_ENCODING. Bit 21 also promises RADOS_BACKOFF,
// OSDMAP_PG_UPMAP and CRUSH_CHOOSE_ARGS; selecting this internal profile is
// therefore conditional on the complete profile's caller/codec/control gates.
// NEW_OSDOPREPLY_ENCODING (58) is a separate explicit profile below.
// SERVER_SQUID (49) remains omitted from the v8-request profiles.
const replicatedPGV8Features uint64 = 1<<8 | 1<<9 | 1<<21 | 1<<30 | 1<<56 | 1<<57

// Bit 58/incarnation 1 also names CRUSH_TUNABLES5 and FS_FILE_LAYOUT_V2.
// On this OSD-only profile it selects the audited reply wire encoding; it does
// not extend MON's CRUSH admission exception or enable filesystem operations.
const replicatedPGReplyV8Features uint64 = replicatedPGV8Features | 1<<58

// Pinned MOSDOp.h:398-427 and common/tracer.h !HAVE_JAEGER implement the
// untraced v9 envelope. The full SERVER_SQUID mask is incarnation 2 (49|57).
// CRUSH_MSR is a distinct feature (38|57) and is not enabled here.
const replicatedPGRequestV9Features uint64 = replicatedPGReplyV8Features | 1<<49 | 1<<57

func (a ServiceAuth) replicatedPGV8() bool {
	return a.ReplicatedPGV8 || a.ReplicatedPGReplyV8 || a.ReplicatedPGRequestV9
}
func (a ServiceAuth) replicatedPGReplyV8() bool {
	return a.ReplicatedPGReplyV8 || a.ReplicatedPGRequestV9
}
func (a ServiceAuth) replicatedPGRequestV9() bool { return a.ReplicatedPGRequestV9 }
func (a ServiceAuth) osdCachePools() bool         { return a.OSDCachePools }

func handshakeFeatures(role uint8, auth Authenticator) (supported, required uint64) {
	supported, required = featuresForRole(role), RequiredFeatures
	if role == 1 {
		if profile, ok := auth.(interface{ osdCachePoolsMON() bool }); ok && profile.osdCachePoolsMON() {
			supported |= 1 << 35
			required |= 1 << 35
		}
		if profile, ok := auth.(interface{ mdsMapsMON() bool }); ok && profile.mdsMapsMON() {
			// MMDSMap current encoding requires MDSENC (bit 29).
			supported |= 1 << 29
			required |= 1 << 29
		}
		if profile, ok := auth.(interface{ replicatedPGV8MON() bool }); ok && profile.replicatedPGV8MON() {
			// include/ceph_features.h OSDHASHPSPOOL, bit 30/incarnation 1.
			// MON admission precedes choosing an OSD target, so only this
			// fixed opt-in pool capability is declared on the MON session.
			supported |= 1 << 30
			required |= 1 << 30
		}
	}
	if role == 4 {
		if profile, ok := auth.(interface{ osdCachePools() bool }); ok && profile.osdCachePools() {
			supported |= 1 << 35
			required |= 1 << 35
		}
		// The private boolean seam preserves the fixed ServiceAuth policy
		// through internal authentication wrappers without exposing mask bits.
		if profile, ok := auth.(interface{ replicatedPGV8() bool }); ok && profile.replicatedPGV8() {
			supported |= replicatedPGV8Features
			required |= replicatedPGV8Features
		}
		if profile, ok := auth.(interface{ replicatedPGReplyV8() bool }); ok && profile.replicatedPGReplyV8() {
			supported |= replicatedPGReplyV8Features
			required |= replicatedPGReplyV8Features
		}
		if profile, ok := auth.(interface{ replicatedPGRequestV9() bool }); ok && profile.replicatedPGRequestV9() {
			supported |= replicatedPGRequestV9Features
			required |= replicatedPGRequestV9Features
		}
	}
	return supported, required
}

func (a ServiceAuth) Initial() ([]byte, error)      { return a.Authorizer.Payload(nil) }
func (a ServiceAuth) More(p []byte) ([]byte, error) { return a.Authorizer.Payload(p) }
func (a ServiceAuth) Done(_ uint64, p []byte, requireSecret bool) (cephx.Key, []byte, error) {
	secret, err := a.Authorizer.Finish(p, requireSecret)
	return a.Authorizer.Key(), secret, err
}

func authPayloadError(err error) error {
	// Authenticators can also fail while generating local proofs. Mark only
	// peer encoding failures whose EOF could otherwise resemble network loss;
	// explicit rejection and local/cryptographic errors retain their classes.
	var rejection *cephx.AuthenticationError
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

type Transport struct {
	Conn     net.Conn
	Reader   *transport.Reader
	Writer   *transport.Writer
	GlobalID uint64
	Features uint64 // Intersection of local and peer Messenger feature sets.
	// Resume is the stateful Messenger identity of a fresh MDS/CephFS
	// connection: what a later SESSION_RECONNECT must present.
	Resume ResumeState
	// PeerSequence is the peer's last received message sequence reported by
	// SESSION_RECONNECT_OK on a resumed transport.
	PeerSequence uint64
	// Compression is the negotiated onwire method (CompAlgNone when none). The
	// Reader/Writer already carry it; this is for observation.
	Compression transport.CompressionAlgorithm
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
	instance *Instance
}

// ErrSessionReset reports a SESSION_RESET answer to SESSION_RECONNECT: the
// server holds no resumable session, so message continuity is lost.
var ErrSessionReset = errors.New("ceph messenger: peer reset the stateful session")

// Handshake takes ownership of conn, closing it on failure. The context and
// deadline govern only setup; a successful connection has its deadline cleared.
func Handshake(ctx context.Context, conn net.Conn, target ceph.Address, role uint8, expectedID uint64, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration) (*Transport, error) {
	return handshake(ctx, conn, target, role, expectedID, auth, mode, limit, timeout, lossyHandshake, nil, nil)
}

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
// instance. An Instance is safe for concurrent use; its nonce never changes.
type Instance struct {
	nonce     uint32
	globalSeq atomic.Uint64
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

// HandshakeInstance is Handshake identifying as instance: its nonce and its
// next global sequence. instance must not be nil.
func HandshakeInstance(ctx context.Context, conn net.Conn, target ceph.Address, role uint8, expectedID uint64, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration, instance *Instance) (*Transport, error) {
	if instance == nil {
		conn.Close()
		return nil, errors.New("ceph messenger: client instance required")
	}
	return handshake(ctx, conn, target, role, expectedID, auth, mode, limit, timeout, lossyHandshake, nil, instance)
}

// HandshakeFreshMDS authenticates one fresh Messenger connection to an active
// MDS rank, including rank zero. It takes ownership of conn. It does not open a
// CephFS session, reconnect, resume or replay messages. The context governs setup
// only; after success the owner must close the transport on failure or shutdown.
// The MDS CLIENT policy is stateful_server(0) (src/ceph_mds.cc,
// src/msg/Policy.h), so the client sends flags 0 and a nonzero random cookie
// and requires a ServerIdent with flags 0, a nonzero server cookie, the target
// address and the exact rank (src/msg/async/ProtocolV2.cc). Required features
// are exactly MSG_ADDR2; MON or OSD profile features are never copied. Reset,
// Retry, RetryGlobal, ReconnectOK, SessionReconnect and Wait are terminal here.
// ServerIdent proves the rank, not a daemon GID: the MDS service key is
// shared, and no FSCID is asserted. Standby-replay identities, which use the
// daemon GID (src/mds/MDSRank.cc), are outside this profile.
//
// A non-nil instance supplies the address nonce and global sequence; nil
// samples a nonce for this transport alone.
func HandshakeFreshMDS(ctx context.Context, conn net.Conn, target ceph.Address, rank int32, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration, instance *Instance) (*Transport, error) {
	if rank < 0 {
		conn.Close()
		return nil, errors.New("ceph messenger: fresh MDS connection requires a nonnegative active rank")
	}
	return handshake(ctx, conn, target, 2, uint64(rank), auth, mode, limit, timeout, freshMDSHandshake, nil, instance)
}

// CephFSFeatures adds the Messenger features whose CephFS client encodings
// and MDS behaviors are implemented: FLOCK (3) and EXPORT_PEER (37) select
// MClientCaps v12 with flock/peer/barrier fields, DIRLAYOUTHASH (7) dir
// layouts, REPLY_CREATE_INODE (27) the created inode in create replies,
// CREATEPOOLID (26) caller pool IDs in open args, MDS_INLINE_DATA (40) inline
// data in caps and inodes, MDS_QUOTA (47) quota fields and MClientQuota, and
// FS_FILE_LAYOUT_V2 (58) pool namespaces. Pinned include/ceph_features.h.
const CephFSFeatures uint64 = Features | 1<<3 | 1<<7 | 1<<26 | 1<<27 | 1<<37 | 1<<40 | 1<<47 | 1<<58

// HandshakeFreshCephFS is HandshakeFreshMDS for a CephFS client profile. The
// MDS must support every CephFSFeatures bit; a server lacking one is refused
// before any CephFS message, instead of falling back to older encodings.
func HandshakeFreshCephFS(ctx context.Context, conn net.Conn, target ceph.Address, rank int32, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration, instance *Instance) (*Transport, error) {
	if rank < 0 {
		conn.Close()
		return nil, errors.New("ceph messenger: fresh MDS connection requires a nonnegative active rank")
	}
	return handshake(ctx, conn, target, 2, uint64(rank), auth, mode, limit, timeout, freshCephFSHandshake, nil, instance)
}

// HandshakeResumeCephFS authenticates a new connection to the same MDS and
// resumes the stateful Messenger session described by state with
// SESSION_RECONNECT instead of ClientIdent. On success PeerSequence tells the
// caller which retained outgoing messages the server already received. RETRY
// and RETRY_GLOBAL are answered within a fixed bound; RESET returns
// ErrSessionReset and WAIT is terminal. It never falls back to a fresh ident.
// Every attempt, and every RETRY_GLOBAL answer, advances the global sequence
// of the client instance that identified the session, so a later fresh
// identification of that instance takes a higher one.
// The frame is the pinned src/msg/async/frames_v2.h ReconnectFrame; the server
// finds the existing connection by the address vector and nonce
// (ProtocolV2::handle_reconnect).
func HandshakeResumeCephFS(ctx context.Context, conn net.Conn, target ceph.Address, rank int32, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration, state ResumeState) (*Transport, error) {
	if rank < 0 || len(state.Addresses) == 0 || state.ClientCookie == 0 || state.ServerCookie == 0 || state.GlobalID == 0 || state.instance == nil {
		conn.Close()
		return nil, errors.New("ceph messenger: incomplete stateful MDS resume state")
	}
	return handshake(ctx, conn, target, 2, uint64(rank), auth, mode, limit, timeout, freshCephFSHandshake, &state, nil)
}

// DaemonIdentity is the messenger identity a daemon role presents when it
// dials: its HELLO entity type, its CLIENT_IDENT numeric name and address
// vector, and the CLIENT_IDENT feature masks. A stock daemon's messenger
// presents its own entity name and bound addresses this way
// (ProtocolV2::send_client_ident at the pinned tag); the peer takes the
// message source from them (entity_name_t(HELLO type, CLIENT_IDENT gid)) and
// a MON records the address vector as the daemon's address. Required must
// contain MSG_ADDR2 and lie within Supported.
type DaemonIdentity struct {
	EntityType          uint8
	ID                  uint64
	Addresses           []ceph.Address
	Supported, Required uint64
	// Instance, when set, supplies the CLIENT_IDENT global sequence: its
	// next value, so the daemon's connections present increasing values as
	// one stock messenger's do (AsyncMessenger::get_global_seq). Its nonce
	// is not used; Addresses are presented as given.
	Instance *Instance
}

// HandshakeDaemon is Handshake presenting self instead of a client
// identity. The session is lossy: the connector sends flag LOSSY with a zero
// cookie, as Policy::lossy_client does, and requires a SERVER_IDENT with flag
// LOSSY, which every stateless_server policy answers. The CLIENT_IDENT global
// sequence is self.Instance's next value, or sampled for this connection
// when self.Instance is nil. Nothing of self is inferred from the HELLO
// exchange or the socket.
func HandshakeDaemon(ctx context.Context, conn net.Conn, target ceph.Address, role uint8, expectedID uint64, auth Authenticator, self DaemonIdentity, mode ConnectionMode, limit uint32, timeout time.Duration) (*Transport, error) {
	if self.EntityType == 0 || len(self.Addresses) == 0 || self.Required&RequiredFeatures != RequiredFeatures || self.Required&^self.Supported != 0 {
		conn.Close()
		return nil, errors.New("ceph messenger: invalid daemon identity")
	}
	self.Addresses = slices.Clone(self.Addresses)
	return handshakeAs(ctx, conn, target, role, expectedID, auth, mode, limit, timeout, lossyHandshake, nil, self.Instance, &self)
}

type handshakePolicy uint8

const (
	lossyHandshake handshakePolicy = iota
	freshMDSHandshake
	freshCephFSHandshake
	monMgrcHandshake
)

// handshake is the single owner of conn during setup. It alone installs and
// removes the cancellation hook, sets and clears the socket deadline, closes
// the socket on failure and labels the failing stage. The phases below see only
// an io.ReadWriter and return no transport: a Transport is constructed once,
// here, after the final phase has succeeded and setup ownership has ended.
func handshake(ctx context.Context, conn net.Conn, target ceph.Address, role uint8, expectedID uint64, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration, policy handshakePolicy, resume *ResumeState, instance *Instance) (*Transport, error) {
	return handshakeAs(ctx, conn, target, role, expectedID, auth, mode, limit, timeout, policy, resume, instance, nil)
}

// handshakeAs is handshake with an optional daemon identity (self), which
// replaces the client identity of a lossy identification.
func handshakeAs(ctx context.Context, conn net.Conn, target ceph.Address, role uint8, expectedID uint64, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration, policy handshakePolicy, resume *ResumeState, instance *Instance, self *DaemonIdentity) (_ *Transport, err error) {
	if target.Endpoint.IsValid() {
		// Retain the target's wire family, including mapped IPv6. IPv6 scope
		// is carried by ScopeID rather than a Go address zone.
		target.Endpoint = netip.AddrPortFrom(target.Endpoint.Addr().WithZone(""), target.Endpoint.Port())
	}
	stage := "banner"
	cancelDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(cancelDone)
		conn.Close()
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
			conn.Close()
		}
		if ctx.Err() != nil && !preserveFailure {
			err = ctx.Err()
			conn.Close()
		}
		if err != nil {
			err = fmt.Errorf("ceph messenger %s: %w", stage, err)
		}
	}()
	if mode != SecureMode && mode != CRCMode {
		return nil, errors.New("ceph messenger: invalid connection mode")
	}
	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err = conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	helloType := uint8(0)
	if self != nil {
		helloType = self.EntityType
	}
	channel, err := authenticateChannel(conn, &stage, target, role, auth, mode, limit, helloType)
	if err != nil {
		return nil, err
	}
	var admitted admission
	if resume != nil {
		admitted, err = channel.resume(&stage, *resume)
	} else {
		admitted, err = channel.identify(&stage, target, role, expectedID, auth, policy, instance, self)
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
		Conn: conn, Reader: channel.r, Writer: channel.w, GlobalID: channel.globalID,
		Features: admitted.features, Resume: admitted.resume, PeerSequence: admitted.peerSequence,
		Compression: channel.compression,
	}, nil
}

// authenticatedChannel is the success boundary of the authenticated-channel
// phase: CephX completed with AUTH_DONE in the requested mode, both transcript
// signatures verified, the selected frame mode installed and compression
// negotiated. It holds no socket ownership; its owner is handshake.
type authenticatedChannel struct {
	r *transport.Reader
	w *transport.Writer
	// globalID is the CephX identity from AUTH_DONE. localAddr is this client's
	// address as reported by the peer's HELLO.
	globalID    uint64
	localAddr   ceph.Address
	compression transport.CompressionAlgorithm
}

func (c *authenticatedChannel) write(tag transport.Tag, p []byte) error {
	return c.w.Write(transport.Frame{Tag: tag, Segments: [][]byte{p}})
}

// admission is what identification or resume adds to an authenticated
// channel. It is not a transport; only handshake publishes one.
type admission struct {
	features     uint64
	resume       ResumeState
	peerSequence uint64
}

// authenticateChannel runs banner, HELLO, the CephX exchange, transcript
// authentication, frame-mode transition and compression negotiation. Every
// frame from the banner through AUTH_DONE is recorded, within 1 MiB per
// direction, for the AUTH_SIGNATURE exchange. On failure the channel is
// discarded and its owner closes the socket.
func authenticateChannel(conn io.ReadWriter, stage *string, target ceph.Address, role uint8, auth Authenticator, mode ConnectionMode, limit uint32, helloType uint8) (*authenticatedChannel, error) {
	rx := &recordingReader{Reader: conn, active: true}
	tx := &recordingWriter{Writer: conn, active: true}
	c := &authenticatedChannel{r: transport.NewReader(rx, limit), w: transport.NewWriter(tx, limit)}
	local := transport.Banner{Supported: transport.Revision1 | transport.Compression, Required: transport.Revision1}
	if err := transport.WriteFull(tx, local.Encode()); err != nil {
		return nil, err
	}
	peer, err := transport.ReadBanner(rx, local)
	if err != nil {
		return nil, err
	}
	*stage = "hello"
	self := uint8(8)
	if helloType != 0 {
		self = helloType
	} else if identity, ok := auth.(interface{ entityType() uint8 }); ok {
		self = identity.entityType()
	}
	if c.localAddr, err = c.exchangeHello(target, self, role); err != nil {
		return nil, err
	}
	*stage = "authentication"
	sessionKey, secret, err := c.exchangeAuth(tx, auth, mode)
	if err != nil {
		return nil, err
	}
	*stage = "signature"
	if err := c.verifyTranscripts(rx, tx, sessionKey, secret, mode); err != nil {
		return nil, err
	}
	if peer.Supported&transport.Compression != 0 {
		*stage = "compression negotiation"
		if c.compression, err = c.negotiateCompression(mode); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// exchangeHello sends this identity's entity type and returns its address as
// reported by the peer.
func (c *authenticatedChannel) exchangeHello(target ceph.Address, self, role uint8) (ceph.Address, error) {
	hello := wire.Encoder{}
	hello.U8(self)
	target.Encode(&hello)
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
	myAddr := ceph.DecodeAddress(hd)
	if err = hd.Done(); err != nil {
		return ceph.Address{}, fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	if peerRole != role {
		return ceph.Address{}, errors.New("ceph messenger: unexpected daemon role")
	}
	return myAddr, nil
}

// exchangeAuth offers exactly one CephX method and connection mode, follows at
// most eight server replies and completes only on AUTH_DONE selecting that
// mode. Secure mode additionally requires a 40-byte connection secret.
func (c *authenticatedChannel) exchangeAuth(tx *recordingWriter, auth Authenticator, mode ConnectionMode) (cephx.Key, []byte, error) {
	payload, err := auth.Initial()
	if err != nil {
		return cephx.Key{}, nil, err
	}
	authReq := wire.Encoder{}
	authReq.U32(2)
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
		return cephx.Key{}, nil, err
	}
	for round := 0; round < 8; round++ {
		f, err := c.r.Read()
		if err != nil {
			return cephx.Key{}, nil, err
		}
		if len(f.Segments) != 1 {
			return cephx.Key{}, nil, message.ErrFrame
		}
		d := wire.NewDecoder(f.Segments[0])
		switch f.Tag {
		case transport.AuthReplyMore:
			payload = d.Bytes()
			if err = d.Done(); err != nil {
				return cephx.Key{}, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
			reply, err := auth.More(payload)
			if err != nil {
				return cephx.Key{}, nil, authPayloadError(err)
			}
			e := wire.Encoder{}
			e.Bytes(reply)
			if err = writeAuth(transport.AuthRequestMore, e.Data); err != nil {
				return cephx.Key{}, nil, err
			}
		case transport.AuthBadMethod:
			method, code := d.U32(), int32(d.U32())
			for field := 0; field < 2; field++ {
				n := d.Count(4, 32) // allowed methods and allowed connection modes
				for i := 0; i < n; i++ {
					d.U32()
				}
			}
			if err := d.Done(); err != nil {
				return cephx.Key{}, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
			return cephx.Key{}, nil, &cephx.AuthenticationError{Method: method, Code: code}
		case transport.AuthDone:
			globalID := d.U64()
			selectedMode := d.U32()
			payload = d.Bytes()
			if err = d.Done(); err != nil {
				return cephx.Key{}, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
			if selectedMode != uint32(mode) {
				return cephx.Key{}, nil, fmt.Errorf("ceph messenger: server selected connection mode %d, requested %d", selectedMode, mode)
			}
			sessionKey, secret, err := auth.Done(globalID, payload, mode == SecureMode)
			if err != nil {
				return cephx.Key{}, nil, authPayloadError(err)
			}
			if mode == SecureMode && len(secret) < 40 {
				return cephx.Key{}, nil, errors.New("ceph messenger: incomplete authentication")
			}
			c.globalID = globalID
			return sessionKey, secret, nil
		default:
			return cephx.Key{}, nil, fmt.Errorf("%w: tag %d during authentication", message.ErrFrame, f.Tag)
		}
	}
	return cephx.Key{}, nil, errors.New("ceph messenger: incomplete authentication")
}

// verifyTranscripts installs the selected frame mode, then exchanges and
// checks AUTH_SIGNATURE over the exact recorded transcripts. CRC keeps the
// plaintext frame codec, but still authenticates both transcripts using the
// CephX session key before admitting a session.
func (c *authenticatedChannel) verifyTranscripts(rx *recordingReader, tx *recordingWriter, sessionKey cephx.Key, secret []byte, mode ConnectionMode) error {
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
	rx.data.Reset()
	tx.data.Reset()
	return nil
}

// negotiateCompression offers compression only on CRC-mode connections for
// now; the secure frame path is not yet wired for it. CompressionRequest
// carries is_compress (1 byte) then a u32 count and u32 method ids.
func (c *authenticatedChannel) negotiateCompression(mode ConnectionMode) (transport.CompressionAlgorithm, error) {
	offer := mode == CRCMode && len(transport.SupportedCompressionMethods) > 0
	e := wire.Encoder{}
	if offer {
		e.U8(1)
		e.U32(uint32(len(transport.SupportedCompressionMethods)))
		for _, method := range transport.SupportedCompressionMethods {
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
	if !offer || !transport.CompressionSupported(method) {
		return transport.CompAlgNone, fmt.Errorf("ceph messenger: server selected unsupported compression method %d", method)
	}
	if err = c.r.EnableCompression(method); err != nil {
		return transport.CompAlgNone, err
	}
	if err = c.w.EnableCompression(method, 0); err != nil {
		return transport.CompAlgNone, err
	}
	return method, nil
}

// resume presents the original stateful identity with SESSION_RECONNECT. The
// authenticated CephX identity must be the original session's.
func (c *authenticatedChannel) resume(stage *string, state ResumeState) (admission, error) {
	*stage = "session reconnect"
	if c.globalID != state.GlobalID {
		return admission{}, fmt.Errorf("%w: resumed MDS authenticated a different client identity", transport.ErrAuthentication)
	}
	resumed, peerSequence, err := reconnect(c.r, c.write, state)
	if err != nil {
		return admission{}, err
	}
	return admission{features: state.Features, resume: resumed, peerSequence: peerSequence}, nil
}

// identify performs fresh ClientIdent/ServerIdent identification with the
// role-specific feature policy and session flags.
func (c *authenticatedChannel) identify(stage *string, target ceph.Address, role uint8, expectedID uint64, auth Authenticator, policy handshakePolicy, instance *Instance, self *DaemonIdentity) (admission, error) {
	var random [8]byte
	*stage = "session identification"
	if _, err := rand.Read(random[:]); err != nil {
		return admission{}, err
	}
	if instance == nil {
		// A transport of its own: a nonce and a global sequence for this
		// identification and the resumes of its session alone.
		instance = &Instance{nonce: binary.LittleEndian.Uint32(random[:4])}
		instance.globalSeq.Store(binary.LittleEndian.Uint64(random[:]) >> 1) // room to increase on resume
	}
	// The client instance's identity: every transport of the instance
	// presents its one nonce, so one exact blocklist entry fences all of
	// them, and a global sequence above each earlier identification's and
	// resume attempt's.
	globalSeq, err := instance.nextGlobalSeq(0)
	if err != nil {
		return admission{}, err
	}
	myAddr := c.localAddr
	myAddr.Type, myAddr.Nonce = 2, instance.nonce
	if myAddr.Endpoint.IsValid() {
		myAddr.Endpoint = netip.AddrPortFrom(myAddr.Endpoint.Addr(), 0)
	}
	presented, name := []ceph.Address{myAddr}, c.globalID
	if self != nil {
		presented, name = self.Addresses, self.ID
	}
	ident := wire.Encoder{}
	ceph.EncodeAddresses(&ident, presented)
	target.Encode(&ident)
	if named, ok := auth.(interface{ clientIdentName() (uint64, bool) }); ok && self == nil {
		if n, ok := named.clientIdentName(); ok {
			name = n
		}
	}
	ident.U64(name)
	ident.U64(globalSeq)
	supportedFeatures, requiredFeatures := handshakeFeatures(role, auth)
	if self != nil {
		supportedFeatures, requiredFeatures = self.Supported, self.Required
	}
	flags, cookie := sessionFlagLossy, uint64(0)
	if policy == monMgrcHandshake {
		// Native default Policy(): not lossy, so flags 0 and a cookie.
		supportedFeatures, requiredFeatures = MonMgrcFeatures, RequiredFeatures
		if cookie, err = newCookie(); err != nil {
			return admission{}, err
		}
		flags = 0
	}
	if policy == freshMDSHandshake || policy == freshCephFSHandshake {
		// Pinned ProtocolV2.cc:1963-1980: a fresh stateful connection has a
		// nonzero client cookie and no LOSSY flag. Never offer MON/OSD policy
		// extensions, even if an authentication wrapper exposes their seams.
		supportedFeatures, requiredFeatures = Features, RequiredFeatures
		if policy == freshCephFSHandshake {
			supportedFeatures, requiredFeatures = CephFSFeatures, CephFSFeatures&^Features|RequiredFeatures
		}
		var cookieRandom [8]byte
		if _, err := rand.Read(cookieRandom[:]); err != nil {
			return admission{}, err
		}
		cookie = binary.LittleEndian.Uint64(cookieRandom[:])
		if cookie == 0 {
			cookie = 1
		}
		flags = 0
	}
	ident.U64(supportedFeatures)
	ident.U64(requiredFeatures)
	ident.U64(flags)
	ident.U64(cookie)
	if err := c.write(transport.ClientIdent, ident.Data); err != nil {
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
		return admission{}, fmt.Errorf("%w: peer requires 0x%016x", transport.ErrFeatures, missing)
	}
	if f.Tag != transport.ServerIdent {
		return admission{}, fmt.Errorf("%w: expected server ident, got %d", message.ErrFrame, f.Tag)
	}
	id := wire.NewDecoder(f.Segments[0])
	serverAddresses := ceph.DecodeAddresses(id)
	serverID := id.U64()
	id.U64()
	supported, required := id.U64(), id.U64()
	serverFlags := id.U64()
	serverCookie := id.U64()
	if err = id.Done(); err != nil {
		return admission{}, fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	if !slices.Contains(serverAddresses, target) {
		return admission{}, fmt.Errorf("%w: server identification does not include target address", transport.ErrAuthentication)
	}
	if (role == 4 || policy == freshMDSHandshake || policy == freshCephFSHandshake || expectedID != 0) && serverID != expectedID {
		return admission{}, errors.New("ceph messenger: unexpected daemon ID")
	}
	if requiredFeatures&^supported != 0 || required&^supportedFeatures != 0 {
		return admission{}, transport.ErrFeatures
	}
	// SERVER_IDENT is authoritative. The ordinary policy remains lossy.
	// Fresh MDS admits a single stateful transport, without retaining cookies
	// for recovery. Any loss is terminal; it cannot become a resumed session.
	if policy == monMgrcHandshake {
		// A MGR's DaemonServer answers a MON lossy_client: the session is
		// lossy from here, as native handle_server_ident makes it.
		if serverFlags != sessionFlagLossy {
			return admission{}, fmt.Errorf("%w: mon-mgrc requires a lossy MGR session, got flags %#x", transport.ErrFeatures, serverFlags)
		}
	} else if policy != lossyHandshake {
		if serverFlags != 0 || serverCookie == 0 {
			return admission{}, fmt.Errorf("%w: fresh MDS requires stateful flags 0 and a nonzero server cookie", transport.ErrFeatures)
		}
	} else if serverFlags != sessionFlagLossy {
		return admission{}, fmt.Errorf("%w: unsupported session flags %#x", transport.ErrFeatures, serverFlags)
	}
	admitted := admission{features: supported & supportedFeatures}
	if policy == freshMDSHandshake || policy == freshCephFSHandshake {
		admitted.resume = ResumeState{Addresses: []ceph.Address{myAddr}, ClientCookie: cookie, ServerCookie: serverCookie, GlobalSeq: globalSeq, Features: admitted.features, GlobalID: c.globalID, instance: instance}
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
		e := wire.Encoder{}
		ceph.EncodeAddresses(&e, state.Addresses)
		e.U64(state.ClientCookie)
		e.U64(state.ServerCookie)
		e.U64(state.GlobalSeq)
		e.U64(state.ConnectSeq)
		e.U64(state.InSeq)
		if err := write(transport.SessionReconnect, e.Data); err != nil {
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
		case transport.SessionReconnectOK:
			sequence := d.U64()
			if err := d.Done(); err != nil {
				return state, 0, fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
			return state, sequence, nil
		case transport.SessionRetry:
			// The server holds a newer connect sequence: continue above it.
			seq := d.U64()
			if err := d.Done(); err != nil || seq == ^uint64(0) {
				return state, 0, fmt.Errorf("%w: invalid session retry", message.ErrFrame)
			}
			state.ConnectSeq = seq + 1
		case transport.SessionRetryGlobal:
			seq := d.U64()
			if err := d.Done(); err != nil || seq == ^uint64(0) {
				return state, 0, fmt.Errorf("%w: invalid global session retry", message.ErrFrame)
			}
			// Pinned handle_session_retry_global: the instance's sequence
			// moves above the peer's, for this and every later attempt.
			if state.GlobalSeq, err = state.instance.nextGlobalSeq(seq); err != nil {
				return state, 0, err
			}
		case transport.SessionReset:
			d.Bool()
			if err := d.Done(); err != nil {
				return state, 0, fmt.Errorf("%w: %w", message.ErrFrame, err)
			}
			return state, 0, ErrSessionReset
		case transport.Wait:
			return state, 0, fmt.Errorf("%w: peer asked to wait during session resume", message.ErrFrame)
		default:
			return state, 0, fmt.Errorf("%w: tag %d during session resume", message.ErrFrame, f.Tag)
		}
	}
	return state, 0, errors.New("ceph messenger: stateful session resume retries exhausted")
}
