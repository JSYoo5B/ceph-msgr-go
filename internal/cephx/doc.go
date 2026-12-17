// Package cephx implements Tentacle client and daemon authentication,
// including MON authentication service and ticket issuance. Callers own
// credential selection and authorization policy.
//
// The exchanges ride Messenger AuthRequest/ReplyMore/RequestMore/Done frames
// (the session's MonAuth and ceph.EntityTypeAuth adapters). A client.* identity's
// tickets are renewed by a new handshake. A daemon identity, a
// NewMgrDaemon, NewMDSDaemon or NewOSDDaemon principal, names its
// corresponding entity type, requests the fixed native mask of that daemon (MON,
// OSD, MDS, MGR and AUTH), and renews in session through MAuth/MAuthReply
// (types 17/18) with RenewalRequest and FinishRenewal; it fetches the
// rotating secrets of its own service with RotatingRequest.
// For a client.*, AUTH and MGR tickets are always
// requested and OSD and MDS only when enabled; unsupported or incomplete
// service masks and unrequested service authorizers are refused before any
// proof is produced, and all services travel with the AUTH request (no
// separate principal-session-key request). A MON ticket reply is parsed
// completely before GlobalID and tickets are replaced, so an invalid later
// entry publishes nothing, and an explicit server result is kept in
// ceph.AuthenticationError. Secure mode requires a connection secret of at least
// 40 bytes from the MON and a v2 AuthorizeReply with such a secret from a
// service; CRC accepts an absent secret or a v1 reply, but a nonempty short
// secret fails in both modes and CRC never skips verification of extra
// tickets or of the service's nonce. An authorizer keeps its ticket snapshot
// across renewal. A parsed ticket is a local receipt: it shows neither
// permission, service availability nor native key generation. The service
// side, ServiceVerifier, checks MGR, MDS and OSD service authorizers
// against rotating secrets by exact ID and also handles MON-peer proofs.
//
// Source: ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxClientHandler.cc,
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxServiceHandler.cc and
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxProtocol.h. Proof paths and key
// primitives are checked against source-derived and synthetic vectors, not a
// native encoder.
package cephx
