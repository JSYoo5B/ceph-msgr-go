package policy

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// OSDRoleAuth presents an OSD-role service authorizer on a lossless cluster
// session (LosslessConfig.Authenticator): HELLO entity type OSD, as a stock
// OSD's cluster messenger (entity osd.<id>) does, with an authorizer built
// from the OSD's ticket for the peer's service (cephx.Client.Authorizer).
// The CLIENT_IDENT numeric name is LosslessConfig.Name.
type OSDRoleAuth struct {
	Authorizer *cephx.Authorizer
}

func (a OSDRoleAuth) entityType() uint8             { return uint8(ceph.EntityTypeOSD) }
func (a OSDRoleAuth) Method() uint32                { return ceph.AuthMethodCephX }
func (a OSDRoleAuth) Initial() ([]byte, error)      { return a.Authorizer.Payload(nil) }
func (a OSDRoleAuth) More(p []byte) ([]byte, error) { return a.Authorizer.Payload(p) }
func (a OSDRoleAuth) Done(_ uint64, p []byte, requireSecret bool) (messenger.SessionKey, []byte, error) {
	secret, err := a.Authorizer.Finish(p, requireSecret)
	return signingKey(a.Authorizer.Key()), secret, err
}
