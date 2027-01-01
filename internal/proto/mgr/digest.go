package mgr

import (
	"bytes"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// Digest holds the two raw bufferlists in a MON's MMgrDigest. The returned
// slices own their memory; JSON interpretation belongs to the caller.
type Digest struct {
	MonStatus []byte
	Health    []byte
}

// DecodeDigest reads the front-only MMgrDigest payload in wire order: MON
// status followed by health detail. The logical frame limit includes the
// 41-byte Messenger header. Failure returns no partial digest.
func DecodeDigest(m message.Message, limit uint32) (digest Digest, err error) {
	limit = codec.Limit(limit)
	defer func() {
		if err != nil {
			digest = Digest{}
			err = fmt.Errorf("%w: invalid MON digest: %w", message.ErrFrame, err)
		}
	}()
	d, err := codec.ExactDecoder(m, codec.Header{Type: ceph.MgrDigestMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return Digest{}, err
	}
	monStatus, health := d.Bytes(), d.Bytes()
	if err := d.Done(); err != nil {
		return Digest{}, err
	}
	return Digest{MonStatus: bytes.Clone(monStatus), Health: bytes.Clone(health)}, nil
}

// EncodeMonMgrDigest builds MMgrDigest 1/1: the consumer's mon_status and
// health JSON bufferlists.
func EncodeMonMgrDigest(monStatus, health []byte, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Bytes(monStatus)
	e.Bytes(health)
	return e.Message(codec.Header{Type: ceph.MgrDigestMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}
