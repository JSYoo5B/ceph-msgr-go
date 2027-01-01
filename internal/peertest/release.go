package peertest

// Release describes one synthetic peer. Select peers independently and
// use a common AES credential when any participant predates Squid.
// Wire facts determined from the pinned v17.2.8, v18.2.7, v19.2.8,
// v20.2.6 and v21.2.2 sources (src/mon/MonMap.cc, src/mon/MgrMap.h
// and MgrMap.cc, src/messages/MClientSession.h and MMgrConfigure.h).
// MMgrConfigure is 4/1 across the entire range.
// Supported and CephFS include every bit listed in CEPH_FEATURES_ALL
// and CEPHFS_FEATURES_MDS_SUPPORTED in src/include/ceph_features.h and
// src/mds/cephfs_features.h. The CephFS list includes literal bits 0-4
// reserved for older releases. Required features remain policy-dependent.
type Release struct {
	Major, MonMap, MonInfo, MgrMap uint8
	Session                        uint16
	Supported, CephFS              uint64
}

// Profile returns the wire profile of the selected major release.
func Profile(major uint8) Release {
	switch major {
	case 17:
		return Release{17, 9, 5, 13, 5, 0x3f01cfbf7ffdffff, 0x1fffff}
	case 18:
		return Release{18, 9, 5, 13, 7, 0x3f01cfbffffdffff, 0x3fffff}
	case 19:
		return Release{19, 10, 6, 14, 7, 0x3f03cffffffdffff, 0xffffff}
	case 20:
		return Release{20, 10, 6, 14, 7, 0x3f07fffffffdffff, 0xffffff}
	case 21:
		return Release{21, 10, 6, 14, 7, 0x3f17fffffffdffff, 0xffffff}
	default:
		panic("unsupported synthetic release")
	}
}
