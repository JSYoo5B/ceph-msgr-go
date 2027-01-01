package policy

import (
	"context"
	"errors"
	"net"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// DialOptions describes one connecting handshake.
type DialOptions struct {
	// Target is the peer address sent in HELLO and, for fresh sessions,
	// CLIENT_IDENT. The returned SERVER_IDENT must include it.
	Target ceph.Address
	// Role is the expected HELLO entity type. The MDS and mon-mgrc
	// helpers set it to MDS and MGR respectively.
	Role uint8
	// PeerID checks the SERVER_IDENT numeric name. Nil skips the check,
	// while a pointer to zero requires zero. Fresh MDS uses its rank
	// instead. A resume exchanges no SERVER_IDENT.
	PeerID *uint64
	// Auth performs the authentication exchange for this attempt.
	Auth messenger.Authenticator
	// Profile selects MON or OSD features for Handshake and HandshakeInstance.
	// Fresh MDS and CephFS, HandshakeDaemon and HandshakeMonMgrc use their
	// own masks. HandshakeResumeCephFS retains the session's features.
	Profile Profile
	// Mode is the only connection mode offered to the peer.
	Mode messenger.ConnectionMode
	// Limit bounds each frame during setup and on the returned transport.
	Limit uint32
	// Timeout bounds setup together with the context. Zero selects ten seconds.
	Timeout time.Duration
	// Instance supplies the nonce and global sequence. HandshakeInstance and
	// HandshakeMonMgrc require it. Handshake and fresh MDS sample per connection
	// when nil. HandshakeDaemon ignores this field and uses self.Instance,
	// sampling per connection when it is nil. Resume uses the saved instance.
	Instance *messenger.Instance
}

// PeerID requests an exact numeric identity check, including zero.
func PeerID(id uint64) *uint64 { return &id }

// helloType is the HELLO entity type an authenticator presents: its role's
// (entityType), otherwise CLIENT.
func helloType(auth messenger.Authenticator) uint8 {
	if identity, ok := auth.(interface{ entityType() uint8 }); ok {
		return identity.entityType()
	}
	return uint8(ceph.EntityTypeClient)
}

// clientCompression is the offer of a client connection. A daemon role
// offers what its DaemonIdentity lists.
func clientCompression(self uint8) []messenger.Compression {
	if self != uint8(ceph.EntityTypeClient) {
		return nil
	}
	return []messenger.Compression{messenger.CompressionZstd, messenger.CompressionSnappy}
}

// lossyConfig is the lossy identification of auth toward a peer of role.
func lossyConfig(o DialOptions) messenger.DialConfig {
	supported, required := handshakeFeatures(o.Role, o.Profile)
	config := messenger.DialConfig{Compression: clientCompression(helloType(o.Auth)), Target: o.Target, PeerType: o.Role, PeerID: o.PeerID, Self: helloType(o.Auth), Supported: supported, Required: required, Policy: messenger.LossyClient, Auth: o.Auth, Mode: o.Mode, Limit: o.Limit, Timeout: o.Timeout, Instance: o.Instance}
	if a, ok := o.Auth.(ServiceAuth); ok && a.entity == uint8(ceph.EntityTypeMon) {
		config.Name = &a.rank
	}
	return config
}
func freshMDSConfig(o DialOptions, rank int32, supported, required uint64) messenger.DialConfig {
	o.Role = uint8(ceph.EntityTypeMDS)
	config := lossyConfig(o)
	config.PeerID, config.Policy = PeerID(uint64(rank)), messenger.StatefulClient
	config.Supported, config.Required = supported, required
	config.SharedAddress = true
	return config
}

// Handshake takes ownership of conn, closing it on failure. The context and
// deadline govern only setup; a successful connection has its deadline cleared.
func Handshake(ctx context.Context, conn net.Conn, o DialOptions) (*messenger.Transport, error) {
	return messenger.Dial(ctx, conn, lossyConfig(o))
}

// HandshakeInstance is Handshake identifying as the client instance: its one
// address, shared with the fresh MDS handshakes of the instance
// (messenger.DialConfig.SharedAddress), and its next global sequence.
// o.Instance must not be nil.
func HandshakeInstance(ctx context.Context, conn net.Conn, o DialOptions) (*messenger.Transport, error) {
	if o.Instance == nil {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: client instance required")
	}
	config := lossyConfig(o)
	config.Instance, config.SharedAddress = o.Instance, true
	return messenger.Dial(ctx, conn, config)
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
// A non-nil instance supplies its one address and the global sequence; nil
// samples a nonce for this transport alone.
func HandshakeFreshMDS(ctx context.Context, conn net.Conn, o DialOptions, rank int32) (*messenger.Transport, error) {
	if rank < 0 {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: fresh MDS connection requires a nonnegative active rank")
	}
	// Fresh MDS uses the base mask regardless of the dial profile.
	return messenger.Dial(ctx, conn, freshMDSConfig(o, rank, Features, messenger.RequiredFeatures))
}

// HandshakeStandbyMDS owns conn as HandshakeFreshMDS does, requiring the
// unranked messenger name MDS_RANK_NONE from MDSDaemon::init. Only the
// full FSMap associates the exact address with a standby daemon GID.
func HandshakeStandbyMDS(ctx context.Context, conn net.Conn, o DialOptions) (*messenger.Transport, error) {
	return messenger.Dial(ctx, conn, freshMDSConfig(o, -1, Features, messenger.RequiredFeatures))
}

// HandshakeFreshCephFS is HandshakeFreshMDS for a CephFS client profile. The
// MDS must support every CephFSFeatures bit; a server lacking one is refused
// before any CephFS message, instead of falling back to older encodings.
func HandshakeFreshCephFS(ctx context.Context, conn net.Conn, o DialOptions, rank int32) (*messenger.Transport, error) {
	if rank < 0 {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: fresh MDS connection requires a nonnegative active rank")
	}
	return messenger.Dial(ctx, conn, freshMDSConfig(o, rank, CephFSFeatures, CephFSFeatures&^Features|messenger.RequiredFeatures))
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
func HandshakeResumeCephFS(ctx context.Context, conn net.Conn, o DialOptions, state messenger.ResumeState) (*messenger.Transport, error) {
	config := messenger.DialConfig{Compression: clientCompression(helloType(o.Auth)), Target: o.Target, PeerType: uint8(ceph.EntityTypeMDS), Self: helloType(o.Auth), Auth: o.Auth, Mode: o.Mode, Limit: o.Limit, Timeout: o.Timeout, Policy: messenger.StatefulClient, Resume: &state}
	return messenger.Dial(ctx, conn, config)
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
	// Unbound selects an instance nonce
	// on a port-zero address. It requires Instance and no bound addresses.
	Unbound bool
	// UnboundLossy selects the OSD objecter handshake instead of the default MGR policy.
	UnboundLossy        bool
	EntityType          uint8
	ID                  uint64
	Addresses           []ceph.Address
	Supported, Required uint64
	// Compression is the onwire offer (messenger.DialConfig.Compression).
	Compression []messenger.Compression
	// Instance, when set, supplies the CLIENT_IDENT global sequence: its
	// next value, so the daemon's connections present increasing values as
	// one stock messenger's do (AsyncMessenger::get_global_seq). Its nonce
	// is used only for Unbound. Bound addresses are presented as given.
	Instance *messenger.Instance
}

// HandshakeDaemon is Handshake presenting self instead of a client
// identity. A bound connector presents self.Addresses unchanged, sends
// LOSSY with a zero cookie and requires LOSSY in SERVER_IDENT. An unbound
// connector uses DefaultClient unless UnboundLossy is set and presents the address reported by
// the peer in HELLO with port zero, type msgr2 and the instance nonce.
// CLIENT_IDENT uses the instance's next global sequence or a sampled one
// for a bound identity without an instance.
func HandshakeDaemon(ctx context.Context, conn net.Conn, o DialOptions, self DaemonIdentity) (*messenger.Transport, error) {
	invalidAddress := len(self.Addresses) == 0
	if self.Unbound {
		invalidAddress = len(self.Addresses) != 0 || self.Instance == nil
	}
	if self.EntityType == 0 || invalidAddress || self.Required&messenger.RequiredFeatures != messenger.RequiredFeatures || self.Required&^self.Supported != 0 {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: invalid daemon identity")
	}
	config := lossyConfig(o)
	config.Self, config.Name = self.EntityType, &self.ID
	config.Compression = self.Compression
	config.Addresses, config.Supported, config.Required, config.Instance = slices.Clone(self.Addresses), self.Supported, self.Required, self.Instance
	if self.Unbound {
		if !self.UnboundLossy {
			config.Policy = messenger.DefaultClient
		}
		config.Addresses = nil
	}
	return messenger.Dial(ctx, conn, config)
}
