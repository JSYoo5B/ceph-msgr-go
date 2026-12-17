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

// The handshake variants of the Ceph roles, as messenger.DialConfig: the
// feature masks of the role and profile (handshakeFeatures), the HELLO
// entity type and CLIENT_IDENT numeric name the authenticator presents, the
// session policy, and the daemon ID check: SERVER_IDENT's numeric name must
// be the expected ID for an OSD (role 4), for a stateful MDS session and
// whenever the expected ID is nonzero.

// helloType is the HELLO entity type an authenticator presents: its role's
// (entityType), otherwise CLIENT.
func helloType(auth messenger.Authenticator) uint8 {
	if identity, ok := auth.(interface{ entityType() uint8 }); ok {
		return identity.entityType()
	}
	return uint8(ceph.EntityTypeClient)
}

// lossyConfig is the lossy identification of auth toward a peer of role.
func lossyConfig(target ceph.Address, role uint8, expectedID uint64, auth messenger.Authenticator, mode messenger.ConnectionMode, limit uint32, timeout time.Duration) messenger.DialConfig {
	supported, required := handshakeFeatures(role, auth)
	var peerID *uint64
	if role == uint8(ceph.EntityTypeOSD) || expectedID != 0 {
		peerID = &expectedID
	}
	config := messenger.DialConfig{
		Target: target, PeerType: role, PeerID: peerID,
		Self: helloType(auth), Supported: supported, Required: required, Policy: messenger.LossyClient,
		Auth: auth, Mode: mode, Limit: limit, Timeout: timeout,
	}
	if named, ok := auth.(interface{ clientIdentName() (uint64, bool) }); ok {
		if name, present := named.clientIdentName(); present {
			config.Name = &name
		}
	}
	return config
}

// freshMDSConfig is a fresh stateful identification toward an active MDS
// rank with the given masks; a role authenticator's numeric name applies as
// on a lossy session.
func freshMDSConfig(target ceph.Address, rank int32, auth messenger.Authenticator, mode messenger.ConnectionMode, limit uint32, timeout time.Duration, instance *messenger.Instance, supported, required uint64) messenger.DialConfig {
	config := lossyConfig(target, uint8(ceph.EntityTypeMDS), uint64(rank), auth, mode, limit, timeout)
	id := uint64(rank)
	config.PeerID, config.Policy, config.Instance = &id, messenger.StatefulClient, instance
	config.Supported, config.Required = supported, required
	return config
}

// Handshake takes ownership of conn, closing it on failure. The context and
// deadline govern only setup; a successful connection has its deadline cleared.
func Handshake(ctx context.Context, conn net.Conn, target ceph.Address, role uint8, expectedID uint64, auth messenger.Authenticator, mode messenger.ConnectionMode, limit uint32, timeout time.Duration) (*messenger.Transport, error) {
	return messenger.Dial(ctx, conn, lossyConfig(target, role, expectedID, auth, mode, limit, timeout))
}

// HandshakeInstance is Handshake identifying as instance: its nonce and its
// next global sequence. instance must not be nil.
func HandshakeInstance(ctx context.Context, conn net.Conn, target ceph.Address, role uint8, expectedID uint64, auth messenger.Authenticator, mode messenger.ConnectionMode, limit uint32, timeout time.Duration, instance *messenger.Instance) (*messenger.Transport, error) {
	if instance == nil {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: client instance required")
	}
	config := lossyConfig(target, role, expectedID, auth, mode, limit, timeout)
	config.Instance = instance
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
// A non-nil instance supplies the address nonce and global sequence; nil
// samples a nonce for this transport alone.
func HandshakeFreshMDS(ctx context.Context, conn net.Conn, target ceph.Address, rank int32, auth messenger.Authenticator, mode messenger.ConnectionMode, limit uint32, timeout time.Duration, instance *messenger.Instance) (*messenger.Transport, error) {
	if rank < 0 {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: fresh MDS connection requires a nonnegative active rank")
	}
	// Never offer MON/OSD policy extensions, even if an authentication
	// wrapper exposes their seams.
	return messenger.Dial(ctx, conn, freshMDSConfig(target, rank, auth, mode, limit, timeout, instance, Features, messenger.RequiredFeatures))
}

// HandshakeFreshCephFS is HandshakeFreshMDS for a CephFS client profile. The
// MDS must support every CephFSFeatures bit; a server lacking one is refused
// before any CephFS message, instead of falling back to older encodings.
func HandshakeFreshCephFS(ctx context.Context, conn net.Conn, target ceph.Address, rank int32, auth messenger.Authenticator, mode messenger.ConnectionMode, limit uint32, timeout time.Duration, instance *messenger.Instance) (*messenger.Transport, error) {
	if rank < 0 {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: fresh MDS connection requires a nonnegative active rank")
	}
	return messenger.Dial(ctx, conn, freshMDSConfig(target, rank, auth, mode, limit, timeout, instance, CephFSFeatures, CephFSFeatures&^Features|messenger.RequiredFeatures))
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
func HandshakeResumeCephFS(ctx context.Context, conn net.Conn, target ceph.Address, rank int32, auth messenger.Authenticator, mode messenger.ConnectionMode, limit uint32, timeout time.Duration, state messenger.ResumeState) (*messenger.Transport, error) {
	if rank < 0 {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: incomplete stateful MDS resume state")
	}
	config := freshMDSConfig(target, rank, auth, mode, limit, timeout, nil, CephFSFeatures, CephFSFeatures&^Features|messenger.RequiredFeatures)
	config.Resume = &state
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
	EntityType          uint8
	ID                  uint64
	Addresses           []ceph.Address
	Supported, Required uint64
	// Instance, when set, supplies the CLIENT_IDENT global sequence: its
	// next value, so the daemon's connections present increasing values as
	// one stock messenger's do (AsyncMessenger::get_global_seq). Its nonce
	// is not used; Addresses are presented as given.
	Instance *messenger.Instance
}

// HandshakeDaemon is Handshake presenting self instead of a client
// identity. The session is lossy: the connector sends flag LOSSY with a zero
// cookie, as Policy::lossy_client does, and requires a SERVER_IDENT with flag
// LOSSY, which every stateless_server policy answers. The CLIENT_IDENT global
// sequence is self.Instance's next value, or sampled for this connection
// when self.Instance is nil. Nothing of self is inferred from the HELLO
// exchange or the socket.
func HandshakeDaemon(ctx context.Context, conn net.Conn, target ceph.Address, role uint8, expectedID uint64, auth messenger.Authenticator, self DaemonIdentity, mode messenger.ConnectionMode, limit uint32, timeout time.Duration) (*messenger.Transport, error) {
	if self.EntityType == 0 || len(self.Addresses) == 0 || self.Required&messenger.RequiredFeatures != messenger.RequiredFeatures || self.Required&^self.Supported != 0 {
		_ = conn.Close()
		return nil, errors.New("ceph messenger: invalid daemon identity")
	}
	config := lossyConfig(target, role, expectedID, auth, mode, limit, timeout)
	config.Self, config.Name = self.EntityType, &self.ID
	config.Addresses, config.Supported, config.Required, config.Instance = slices.Clone(self.Addresses), self.Supported, self.Required, self.Instance
	return messenger.Dial(ctx, conn, config)
}
