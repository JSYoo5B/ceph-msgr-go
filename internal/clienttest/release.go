package clienttest

import (
	"encoding/base64"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
)

// Release describes one synthetic peer. Select peers independently and
// use a common AES credential when any participant predates Squid.
// Wire facts determined from the pinned v17.2.8, v18.2.7, v19.2.8,
// v20.2.6 and v21.2.2 sources (src/mon/MonMap.cc, src/mon/MgrMap.h
// and MgrMap.cc, src/messages/MClientSession.h and MMgrConfigure.h).
// MMgrConfigure is 4/1 across the entire range.
// Supported and CephFS are the unions of bits named in CEPH_FEATURES_ALL
// and CEPHFS_FEATURES_MDS_SUPPORTED in src/include/ceph_features.h and
// src/mds/cephfs_features.h. Required features remain policy-dependent.
type Release struct {
	Major, MonMap, MonInfo, MgrMap uint8
	Session                        uint16
	Supported, CephFS              uint64
}

// Profile returns the wire profile of the selected major release.
func Profile(major uint8) Release {
	switch major {
	case 17:
		return Release{17, 9, 5, 13, 5, 0x3f01cfbf7ffdffff, 0x1fffe0}
	case 18:
		return Release{18, 9, 5, 13, 7, 0x3f01cfbffffdffff, 0x3fffe0}
	case 19:
		return Release{19, 10, 6, 14, 7, 0x3f03cffffffdffff, 0xffffe0}
	case 20:
		return Release{20, 10, 6, 14, 7, 0x3f07fffffffdffff, 0xffffe0}
	case 21:
		return Release{21, 10, 6, 14, 7, 0x3f17fffffffdffff, 0xffffe0}
	default:
		panic("unsupported synthetic release")
	}
}

// AESCredential returns a test key common to every supported release.
func AESCredential(t testing.TB) (ceph.Key, []byte) {
	t.Helper()
	encoded := peertest.EncodedKey(cephx.AES, 0x27)
	key, err := ceph.ParseKey(base64.StdEncoding.EncodeToString(encoded))
	if err != nil {
		t.Fatal(err)
	}
	return key, encoded
}

// mapProfile allows a test to inject an unsupported minimum into an
// otherwise decodable map, or omit Release when supplying its own MonMap.
func mapProfile(major uint8) Release {
	if major < 17 || major > 21 {
		return Profile(20)
	}
	return Profile(major)
}
