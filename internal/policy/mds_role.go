package policy

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// MDSRoleAuth presents an MDS-role service authorizer on a lossless MDS-peer
// session (LosslessConfig.Authenticator): HELLO entity type MDS, as a stock
// MDS's messenger (entity mds.<name>) does, with an authorizer built from
// the MDS's ticket for the peer's service (cephx.Client.Authorizer). The
// CLIENT_IDENT numeric name is LosslessConfig.NameOf (the messenger name).
type MDSRoleAuth struct {
	Authorizer *cephx.Authorizer
}

func (a MDSRoleAuth) entityType() uint8             { return uint8(ceph.EntityTypeMDS) }
func (a MDSRoleAuth) Method() uint32                { return ceph.AuthMethodCephX }
func (a MDSRoleAuth) Initial() ([]byte, error)      { return a.Authorizer.Payload(nil) }
func (a MDSRoleAuth) More(p []byte) ([]byte, error) { return a.Authorizer.Payload(p) }
func (a MDSRoleAuth) Done(_ uint64, p []byte, requireSecret bool) (messenger.SessionKey, []byte, error) {
	secret, err := a.Authorizer.Finish(p, requireSecret)
	return signingKey(a.Authorizer.Key()), secret, err
}
