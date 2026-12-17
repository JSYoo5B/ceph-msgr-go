package policy

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

// MDSRoleAuth presents an MDS-role service authorizer on a lossless MDS-peer
// session (LosslessConfig.Authenticator): HELLO entity type MDS, as a stock
// MDS's messenger (entity mds.<name>) does, with an authorizer built from
// the MDS's ticket for the peer's service (cephx.Client.Authorizer). The
// CLIENT_IDENT numeric name is LosslessConfig.NameOf (the messenger name).
func MDSRoleAuth(a *cephx.Authorizer) ServiceAuth {
	return ServiceAuth{Authorizer: a, entity: uint8(ceph.EntityTypeMDS)}
}
