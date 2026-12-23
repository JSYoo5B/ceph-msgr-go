package policy

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

const (
	// MGROSDFeatures offers only the base features for the MGR's command objecter.
	MGROSDFeatures uint64 = Features
	// MGROSDRequiredFeatures requires MSG_ADDR2 on an outbound MGR to OSD session.
	MGROSDRequiredFeatures uint64 = messenger.RequiredFeatures
)
