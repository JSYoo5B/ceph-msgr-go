package clienttest

import (
	"encoding/base64"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
)

// Release adds synthetic map builders to the shared handshake profile.
type Release peertest.Release

// Profile selects the map layouts and feature sets for one peer.
func Profile(major uint8) Release { return Release(peertest.Profile(major)) }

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
