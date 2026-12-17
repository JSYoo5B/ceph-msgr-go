package policy

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

// OSDRoleAuth presents an OSD-role service authorizer on a lossless cluster
// session (LosslessConfig.Authenticator): HELLO entity type OSD, as a stock
// OSD's cluster messenger (entity osd.<id>) does, with an authorizer built
// from the OSD's ticket for the peer's service (cephx.Client.Authorizer).
// The CLIENT_IDENT numeric name is LosslessConfig.Name.
func OSDRoleAuth(a *cephx.Authorizer) ServiceAuth {
	return ServiceAuth{Authorizer: a, entity: uint8(ceph.EntityTypeOSD)}
}
