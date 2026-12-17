package daemontest

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
)

func TestPeerTicketInfoReturnsSealError(t *testing.T) {
	session := peertest.EncodedKey(cephx.AES256K, 1)
	blob, err := PeerTicketInfo(cephx.Key{}, session, ceph.EntityTypeOSD, "0", 42)
	if !errors.Is(err, cephx.ErrKey) || blob != nil {
		t.Fatalf("invalid ring key returned %d bytes, error %v", len(blob), err)
	}
}
