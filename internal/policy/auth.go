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
// the HELLO entity type of its identity and the AUTH_MODE_MON exchange, and
// the MON profile selections of the client's options.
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

// entityType is this identity's HELLO entity type: CLIENT (8) for client.*
// and MGR (0x10) for a MGR daemon identity, which a MON then treats as that
// daemon's session (ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc HELLO).
func (a MonAuth) entityType() uint8 {
	if a.Client == nil {
		return 8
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
// client, with the OSD profile selections of the client's options.
type ServiceAuth struct {
	entity     uint8
	rank       uint64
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

func (a ServiceAuth) replicatedPGV8() bool {
	return a.ReplicatedPGV8 || a.ReplicatedPGReplyV8 || a.ReplicatedPGRequestV9
}
func (a ServiceAuth) replicatedPGReplyV8() bool {
	return a.ReplicatedPGReplyV8 || a.ReplicatedPGRequestV9
}
func (a ServiceAuth) replicatedPGRequestV9() bool { return a.ReplicatedPGRequestV9 }
func (a ServiceAuth) osdCachePools() bool         { return a.OSDCachePools }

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
func (a ServiceAuth) clientIdentName() (uint64, bool) {
	return a.rank, a.entity == uint8(ceph.EntityTypeMon)
}

// Profile contains only the capabilities selected for a single dial.
type Profile struct{ MonPG, MonMaps, MonCache, OSDCache, PG, Reply, Request bool }

// ClientProfile collects explicit selections from the client's concrete options.
func ClientProfile(auth messenger.Authenticator) Profile {
	switch a := auth.(type) {
	case *MonAuth:
		return ClientProfile(*a)
	case *ServiceAuth:
		return ClientProfile(*a)
	case MonAuth:
		return Profile{MonPG: a.ReplicatedPGV8, MonMaps: a.MDSMaps, MonCache: a.OSDCachePools}
	case ServiceAuth:
		return Profile{OSDCache: a.OSDCachePools, PG: a.replicatedPGV8(), Reply: a.replicatedPGReplyV8(), Request: a.ReplicatedPGRequestV9}
	}
	return Profile{}
}
