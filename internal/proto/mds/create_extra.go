package mds

import (
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Independently written from pinned Ceph v20.2.4 commit
// 7f793731f1b39eb4f465e960113d2363c311b964: messages/MClientReply.h
// (openc_response_t), include/interval_set.h (encode), mds/Server.cc
// (set_reply_extra_bl) and client/Client.cc (Client::make_request). LGPL-2.1
// sources; no code copied.

// MaxDelegatedInodeRanges bounds the interval count of one openc_response_t.
// The MDS delegates at most mds_client_prealloc_inos inodes (default 1000) to
// a session, so a grant never needs more intervals than that.
const MaxDelegatedInodeRanges uint32 = 1 << 16

// bareCreatedInodeBytes is the REPLY_CREATE_INODE extra: one u64 inode.
const bareCreatedInodeBytes = 8

// DecodeCreateExtra decodes the extra blob of a CREATE reply or of a
// completed-request reply for an inode-creating request. The two native forms
// have disjoint sizes: exactly 8 bytes, or an envelope of at least 18. An
// empty blob (a reply without a created inode) is an error. Within
// openc_response_t the interval count is bounded before allocation, and a
// truncated pair, an empty interval, an interval whose exclusive end does not
// fit in 64 bits, and intervals that are not ascending and disjoint are
// rejected: interval_set encodes a sorted map of nonempty disjoint intervals.
func DecodeCreateExtra(raw []byte) (cephmds.CreateExtra, error) {
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	if len(raw) == bareCreatedInodeBytes {
		c := cephmds.CreateExtra{Ino: d.U64()}
		return c, d.Done()
	}
	bVersion, b := clientStruct(d, 1, 1, 1)
	c := cephmds.CreateExtra{Ino: b.U64(), Delegation: true}
	n := b.Count(16, MaxDelegatedInodeRanges)
	if n != 0 {
		c.Delegated = make([]cephmds.InodeRange, n)
	}
	var end uint64
	for i := range c.Delegated {
		r := cephmds.InodeRange{Start: b.U64(), Length: b.U64()}
		if b.Err() != nil {
			break
		}
		// next is the exclusive end. It must stay above Start: an empty
		// interval and one that reaches or passes 2^64 both fail this.
		next := r.Start + r.Length
		if next <= r.Start || r.Start < end {
			b.Fail(ErrRequest)
			break
		}
		c.Delegated[i], end = r, next
	}
	codec.End(d, bVersion, 1, b)
	if err := d.Done(); err != nil {
		return cephmds.CreateExtra{}, err
	}
	return c, nil
}
