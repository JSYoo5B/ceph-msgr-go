package daemon

import (
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// DetachedAddresses returns a copy of addresses that shares no backing array
// with the source, or nil when addresses is empty. A role publishes an
// address vector through it so that neither the caller nor the session that
// supplied the vector can change the other's copy.
func DetachedAddresses(addresses []ceph.Address) []ceph.Address {
	if len(addresses) == 0 {
		return nil
	}
	return slices.Clone(addresses)
}
