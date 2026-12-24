package mds

// InboundRequest is an MClientRequest received by an MDS. HeadVersion is the
// embedded ceph_mds_request_head's version, 1, 2 or 3, which a stock client
// selects from the CephFS features the MDS advertised (1 without
// 32BITS_RETRY_FWD, 2 without HAS_OWNER_UIDGID, 3 otherwise); the consumer
// may compare it with its advertisement. Below version 3 the head carries no
// owner IDs and OwnerUID/OwnerGID are the caller's, and at version 1 only the
// legacy 8-bit retry and forward counts exist, as the native decoder fills
// them. The MDS role delivers the request's TID in
// daemon/mds.ClientMessage.Transaction.
type InboundRequest struct {
	HeadVersion uint16
	ClientRequest
}
