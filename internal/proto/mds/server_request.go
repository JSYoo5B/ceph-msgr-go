package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// InboundRequest is an MClientRequest received by an MDS. HeadVersion is the
// embedded ceph_mds_request_head's version, 1, 2 or 3, which a stock client
// selects from the CephFS features the MDS advertised (1 without
// 32BITS_RETRY_FWD, 2 without HAS_OWNER_UIDGID, 3 otherwise); the consumer
// may compare it with its advertisement. Below version 3 the head carries no
// owner IDs and OwnerUID/OwnerGID are the caller's, and at version 1 only the
// legacy 8-bit retry and forward counts exist, as the native decoder fills
// them. The request's TID is ClientInbound.TID.
type InboundRequest struct {
	HeadVersion uint16
	ClientRequest
}

// decodeServerRequest decodes a client's MClientRequest 6/1 on a session
// with FS_BTIME (the legacy head is refused) and its data segment. A version
// 3 head must report the pinned struct_len (RequestHeadBytes); the native
// decoder's skip of a larger head is not admitted because no pinned encoder
// writes one. A version 2 or 3 head's legacy 8-bit counts must be the low
// bytes of the 32-bit ones, as the pinned encoder writes them. Releases,
// GIDs and byte strings are bounded before allocation.
func decodeServerRequest(m message.Message, features uint64, limit uint32) (InboundRequest, error) {
	if err := serverEnvelope(m, ceph.ClientRequestMessage, limit, false, true, [2]uint16{6, 1}); err != nil {
		return InboundRequest{}, err
	}
	if features&featureFSBTime == 0 {
		return InboundRequest{}, serverVersion("MClientRequest legacy head (no FS_BTIME) is not implemented")
	}
	var r InboundRequest
	d := cloneFront(m)
	r.HeadVersion = d.U16()
	if d.Err() == nil && (r.HeadVersion < 1 || r.HeadVersion > RequestHeadVersion) {
		return InboundRequest{}, serverVersion("MClientRequest head version %d", r.HeadVersion)
	}
	r.OldestClientTID, r.MDSMapEpoch, r.Flags = d.U64(), d.U32(), d.U32()
	legacyRetry, legacyForward := d.U8(), d.U8()
	releases := uint32(d.U16())
	r.Op, r.CallerUID, r.CallerGID, r.Ino = d.U32(), d.U32(), d.U32(), d.U64()
	copy(r.Args[:], d.Raw(RequestArgsBytes))
	r.Retry, r.Forward = uint32(legacyRetry), uint32(legacyForward)
	if r.HeadVersion >= 2 {
		r.Retry, r.Forward = d.U32(), d.U32()
		if legacyRetry != uint8(r.Retry) || legacyForward != uint8(r.Forward) {
			d.Fail(serverContent("legacy retry/forward bytes differ from the 32-bit counts"))
		}
	}
	r.OwnerUID, r.OwnerGID = r.CallerUID, r.CallerGID
	if r.HeadVersion >= 3 {
		if structLen := d.U32(); d.Err() == nil && structLen != RequestHeadBytes {
			d.Fail(serverContent("request head struct_len %d", structLen))
		}
		r.OwnerUID, r.OwnerGID = d.U32(), d.U32()
	}
	r.Path, r.Path2 = decodeFilePath(d), decodeFilePath(d)
	if releases > MaxRequestReleases || uint64(releases)*requestReleaseBytes > uint64(d.Remaining()) {
		d.Fail(wire.ErrLimit)
		releases = 0
	}
	if releases != 0 {
		r.Releases = make([]RequestRelease, releases)
	}
	for i := range r.Releases {
		rel := RequestRelease{Ino: d.U64(), CapID: d.U64(), Caps: d.U32(), Wanted: d.U32(), Seq: d.U32(), IssueSeq: d.U32(), MSeq: d.U32(), DentrySeq: d.U32()}
		rel.DentryName = string(d.Raw(d.U32()))
		r.Releases[i] = rel
	}
	r.Stamp = decodeTime(d)
	if n := d.Count(8, MaxRequestGIDs); n != 0 {
		r.GIDs = make([]uint64, n)
		for i := range r.GIDs {
			r.GIDs[i] = d.U64()
		}
	}
	r.AlternateName, r.FscryptAuth, r.FscryptFile = cloneOrNil(d.Bytes()), cloneOrNil(d.Bytes()), cloneOrNil(d.Bytes())
	if err := d.Done(); err != nil {
		return InboundRequest{}, serverDecoded(err)
	}
	r.Data = cloneOrNil(m.Data)
	return r, nil
}

// EncodeClientReply builds the MClientReply an MDS answers a request with:
// header 1/1, the request's tid, ceph_mds_reply_head (Result is the Linux
// wire error code, as errorcode32_t writes it on the pinned Linux build),
// then the consumer's trace, extra and snap blobs, each bounded by the frame
// limit and written unchanged.
func EncodeClientReply(r ClientReply, tid uint64, limit uint32) (message.Message, error) {
	if err := serverWithin(limit, uint64(len(r.Trace)), uint64(len(r.Extra)), uint64(len(r.Snap))); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U32(r.Op)
	e.U32(uint32(r.Result))
	e.U32(r.MDSMapEpoch)
	encodeBool(&e, r.Safe)
	encodeBool(&e, r.IsDentry)
	encodeBool(&e, r.IsTarget)
	e.Bytes(r.Trace)
	e.Bytes(r.Extra)
	e.Bytes(r.Snap)
	return serverMessage(ceph.ClientReplyMessage, 1, 1, tid, e.Data, nil, nil, limit)
}

// EncodeRequestForward builds MClientRequestForward 1/1 with the request's
// tid. The pinned constructor asserts client_must_resend, so MustResend
// false is refused with ErrServerMessageContent.
func EncodeRequestForward(f RequestForward, tid uint64, limit uint32) (message.Message, error) {
	if !f.MustResend {
		return message.Message{}, serverContent("MClientRequestForward without client_must_resend")
	}
	e := wire.Encoder{}
	e.U32(uint32(f.DestinationMDS))
	e.U32(uint32(f.Forward))
	encodeBool(&e, f.MustResend)
	return serverMessage(ceph.ClientRequestForwardMessage, 1, 1, tid, e.Data, nil, nil, limit)
}
