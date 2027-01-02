package policy

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// CephX authenticators of the connecting side (messenger.Authenticator).
// Each presents its role's HELLO entity type, and the role authenticators
// their CLIENT_IDENT numeric name, through unexported methods that the
// handshake variants below read; an authenticator embedding one of these
// types keeps them.

// MonAuth is a CephX client's authentication with a MON (cephx.Client):
// the HELLO entity type of its identity and the AUTH_MODE_MON exchange.
type MonAuth struct{ Client *cephx.Client }

// entityType is this identity's HELLO entity type: CLIENT (8) for client.*
// and MGR (0x10) for a MGR daemon identity, which a MON then treats as that
// daemon's session (ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc HELLO).
func (a MonAuth) entityType() uint8 {
	if a.Client == nil {
		return uint8(ceph.EntityTypeClient)
	}
	return uint8(a.Client.EntityType())
}

func (a MonAuth) Method() uint32                { return ceph.AuthMethodCephX }
func (a MonAuth) Initial() ([]byte, error)      { return a.Client.Initial(), nil }
func (a MonAuth) More(p []byte) ([]byte, error) { return a.Client.Challenge(p) }
func (a MonAuth) Done(id uint64, p []byte, requireSecret bool) (messenger.SessionKey, []byte, error) {
	key, secret, err := a.Client.Finish(id, p, requireSecret)
	return signingKey(key), secret, err
}

// ServiceAuth is a CephX service authorizer (cephx.Client.Authorizer) of a
// client or daemon.
type ServiceAuth struct {
	entity     uint8
	rank       uint64
	Authorizer *cephx.Authorizer
}

func (a ServiceAuth) Method() uint32                { return ceph.AuthMethodCephX }
func (a ServiceAuth) Initial() ([]byte, error)      { return a.Authorizer.Payload(nil) }
func (a ServiceAuth) More(p []byte) ([]byte, error) { return a.Authorizer.Payload(p) }
func (a ServiceAuth) Done(_ uint64, p []byte, requireSecret bool) (messenger.SessionKey, []byte, error) {
	secret, err := a.Authorizer.Finish(p, requireSecret)
	return signingKey(a.Authorizer.Key()), secret, err
}

func (a ServiceAuth) entityType() uint8 {
	if a.entity == 0 {
		return uint8(ceph.EntityTypeClient)
	}
	return a.entity
}

// Profile selects fixed capabilities for one client handshake. It cannot
// supply an arbitrary mask or change authentication or transport security.
// Each selection affects only the named peer type.
type Profile struct {
	// MonMgr selects MgrMonSupported for the MGR role dialing a MON.
	MonMgr bool
	// MonFullOSDMap offers the significant raw map encodings to MON only.
	MonFullOSDMap bool
	// MonMaps requires MDSENC on MON sessions for current MDS maps.
	MonMaps bool
	// MonCache requires the cache-pool capability on MON sessions only.
	MonCache bool
	// OSDCache requires the cache-pool capability on OSD sessions only,
	// independently of the request and reply encodings.
	OSDCache bool
	// OSDCrush offers the features of default CRUSH maps on OSD sessions only,
	// for a caller that evaluates them. The peer need not support them.
	OSDCrush bool
	// PG selects the fixed replicated PG request v8 profile on OSD sessions.
	PG bool
	// Reply selects OSD reply v8 and includes PG even when PG is false.
	Reply bool
	// Request selects untraced MOSDOp v9/compat3 and includes Reply and PG.
	// Only the OSD peer (role 4) gains SERVER_SQUID.
	Request bool
}
