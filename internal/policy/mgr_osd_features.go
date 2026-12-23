package policy

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

const (
	// MGROSDFeatures includes the three admission bits required by the dedicated
	// public MGR policy in Tentacle v20.2.4 src/ceph_osd.cc. UID, PGID64 and
	// OSDENC do not change the command encoding or enable object operations.
	MGROSDFeatures uint64 = Features | OSDPeerRequiredFeatures
	// MGROSDRequiredFeatures requires MSG_ADDR2 on an outbound MGR to OSD session.
	MGROSDRequiredFeatures uint64 = messenger.RequiredFeatures
)
