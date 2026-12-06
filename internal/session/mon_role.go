package session

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
)

// MON-role sessions (protocol stage 3). Policies, from
// ceph/ceph/blob/v20.2.4/src/ceph_mon.cc and
// ceph/ceph/blob/v20.2.4/src/msg/Policy.h:
//
//   - MON peers: lossless_peer_reuse(SERVER_LUMINOUS), the Lossless sessions
//     of lossless.go, in both directions, authenticated by a MON-peer
//     authorizer (cephx.NewMonPeerAuthorizer, cephx.NewMonPeerVerifier).
//   - Clients and every other peer type at an accepting MON: stateless
//     servers (Accept), authenticated by the AUTH_MODE_MON exchange
//     (cephx.MonAuthServer).
//   - The mon-mgrc messenger toward a MGR: the default Policy() (not lossy,
//     reset check), so CLIENT_IDENT carries flags 0 and a nonzero cookie;
//     the MGR's DaemonServer gives a MON lossy_client(UID|PGID64)
//     (ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc), so its SERVER_IDENT
//     is LOSSY and native handle_server_ident makes the session lossy. Only
//     that answer is admitted (HandshakeMonMgrc); the session is then an
//     ordinary lossy one.
//
// Feature advertisement (each bit admission-only on its session type: it
// changes no encoding or behaviour of a message the library handles there,
// and the consumer encodes the nested bytes it supplies for the negotiated
// features):
//
//   - MON peers: SERVER_LUMINOUS (21), which a stock MON requires of a MON
//     peer at the handshake, and the quorum bits a stock quorum checks per
//     connection (Monitor::calc_quorum_requirements in
//     ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc): SERVER_KRAKEN (14),
//     SERVER_OCTOPUS (16), SERVER_PACIFIC (20), SERVER_REEF (31),
//     SERVER_QUINCY (33), OSDMAP_ENC (39), SERVER_SQUID (49) and
//     SERVER_TENTACLE (50); their markers 28 and 57 and SERVER_NAUTILUS and
//     CEPHX_V2 are in the base Features. No MON-to-MON message header or
//     field the library decodes reads them. SERVER_LUMINOUS is required of
//     the peer, as the stock policy requires it. And the CRUSH-generation
//     bits of monAdmissionFeatures: OSDMonitor::update_msgr_features
//     (ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc) raises a stock MON's
//     requirement of MON peers to the features its OSDMap's CRUSH map
//     needs, observed as CRUSH_TUNABLES (18), CRUSH_TUNABLES2 (25),
//     CRUSH_TUNABLES3 (41), CRUSH_V4 (48) and CRUSH_TUNABLES5 (58) on a
//     stock Tentacle fixture (TestCephMonRoleIntegration), CRUSH_V2 (36)
//     once a rule needs it. They select CRUSH map encodings inside OSDMap,
//     which are consumer bytes on this session type.
//   - Clients: OSDREPLYMUX (12), which librados requires of every server
//     (ceph/ceph/blob/v20.2.4/src/librados/RadosClient.cc
//     lossy_client(OSDREPLYMUX)); no pinned encoder or decoder reads it
//     outside messenger policies, so it is admission only.
//   - mon-mgrc: UID (0) and PGID64 (9), which DaemonServer requires of a
//     MON; no MGR session message reads them.
//
// OSD and MDS peers require PGID64, and an OSD OSDENC, of a MON
// (ceph/ceph/blob/v20.2.4/src/ceph_osd.cc osd_required,
// ceph/ceph/blob/v20.2.4/src/ceph_mds.cc); those bits select MOSDMap and
// MMDSMap encodings the MON role does not send yet, so a MON acceptor does
// not advertise them and those peers are refused (IDENT_MISSING_FEATURES on
// their side).

const (
	// MonPeerFeatures is what a MON-role endpoint advertises to a MON peer.
	MonPeerFeatures uint64 = Features | monAdmissionFeatures | 1<<14 | 1<<16 | 1<<20 | 1<<21 | 1<<31 | 1<<33 | 1<<39 | 1<<49 | 1<<50
	// MonPeerRequiredFeatures is SERVER_LUMINOUS (21) and MSG_ADDR2.
	MonPeerRequiredFeatures uint64 = 1<<21 | RequiredFeatures
	// MonClientPeerFeatures is what a MON acceptor advertises to a client.
	MonClientPeerFeatures uint64 = Features | 1<<12
	// MonClientPeerRequiredFeatures is the stateless_server(0) mask.
	MonClientPeerRequiredFeatures uint64 = RequiredFeatures
	// MonMgrcFeatures is what the mon-mgrc messenger advertises to a MGR.
	MonMgrcFeatures uint64 = Features | 1<<0 | 1<<9
)

// MonRoleAuth presents a MON-role authorizer (cephx.NewMonPeerAuthorizer or
// cephx.NewMonMgrAuthorizer): HELLO entity type MON and the rank as the
// CLIENT_IDENT numeric name, as a MON's messengers (entity MON(rank)) do.
type MonRoleAuth struct {
	Authorizer *cephx.Authorizer
	Rank       uint64
}

func (a MonRoleAuth) entityType() uint8               { return uint8(cephx.ServiceMon) }
func (a MonRoleAuth) clientIdentName() (uint64, bool) { return a.Rank, true }
func (a MonRoleAuth) Initial() ([]byte, error)        { return a.Authorizer.Payload(nil) }
func (a MonRoleAuth) More(p []byte) ([]byte, error)   { return a.Authorizer.Payload(p) }
func (a MonRoleAuth) Done(_ uint64, p []byte, requireSecret bool) (cephx.Key, []byte, error) {
	secret, err := a.Authorizer.Finish(p, requireSecret)
	return a.Authorizer.Key(), secret, err
}

// HandshakeMonMgrc connects the mon-mgrc messenger of instance to a MGR at
// target: CLIENT_IDENT with flags 0, a nonzero cookie and MonMgrcFeatures,
// admitted only by a LOSSY SERVER_IDENT. A nonzero mgrGID must equal the
// SERVER_IDENT numeric name. It takes ownership of conn.
func HandshakeMonMgrc(ctx context.Context, conn net.Conn, target msgr.Address, mgrGID uint64, auth MonRoleAuth, mode ConnectionMode, limit uint32, timeout time.Duration, instance *Instance) (*Transport, error) {
	if instance == nil || auth.Authorizer == nil {
		conn.Close()
		return nil, errors.New("ceph messenger: mon-mgrc needs an instance and an authorizer")
	}
	return handshake(ctx, conn, target, uint8(cephx.ServiceMgr), mgrGID, auth, mode, limit, timeout, monMgrcHandshake, nil, instance)
}
