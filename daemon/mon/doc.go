// Package mon provides the sessions, authentication and messages a MON
// endpoint uses with other daemons and clients.
//
// The role targets Tentacle (20) and Umbrella (21). The client packages
// start at Quincy (17). A MON minimum of 20 alone cannot establish the
// release of each peer during an upgrade.
//
// # Establish the endpoint
//
// NewEndpoint needs the consumer's identity, secrets and admission
// decisions. Use DialMon and Listen for MON links and incoming service
// sessions. DialManager opens a separate MGR session. Supply explicit caps
// with AllowAll false for Tentacle 20.2.6 and Umbrella. A successful
// handshake does not authorize a command.
//
// # Exchange quorum and service messages
//
// Drain Peer.Next in order. Check the peer identity and session generation
// before applying a vote, accepting a store update or forwarding a request.
// Use Peer.SendMessage to send replies. The consumer runs elections,
// chooses Paxos values, tracks leases and commits, and owns synchronization
// and map distribution.
//
// # Handle disconnects
//
// A lossless MON link can outlive its transport. Closing the listener
// leaves existing MON links alive. Close the peer to retire a link and
// close the endpoint to end all links. A transport acknowledgement cannot
// establish a quorum decision. Check committed state before retrying
// uncertain work.
//
// Each CLIENT_IDENT/SERVER_IDENT exchange that establishes a MON session
// starts a new [PeerIdentity.Generation]. A resumption keeps the generation.
// An acknowledgement completes a [Peer.Send] handle when the peer messenger
// receives the message, independently of application processing.
//
//   - On resumption, the peer's sequence confirms received messages. The
//     remaining messages are sent in order under their original handles.
//   - A partial SESSION_RESET carries both unacknowledged writes and queued
//     messages into the new generation under their original handles.
//   - A full SESSION_RESET discards pending messages. A handle reports an
//     uncertain outcome if a write began and not sent if no write began.
//
// # Release differences
//
// On Umbrella, MON-to-MON sessions offer SERVER_UMBRELLA (52 with 57). The quorum
// incompatibility set requires it for admission. The peer message headers
// remain unchanged.
//
// # Message encoding and delivery
//
// The MON role handles quorum and synchronization messages between monitors
// and service messages exchanged with clients and daemons. Each
// type's fields, header version and refusals are stated beside its codec in
// internal/proto/mon, internal/proto/osd, internal/proto/mgr,
// internal/proto/maps or internal/proto/mds.
//
// Every decoder admits exactly the header version and compat a
// pinned Tentacle encoder of that message writes for the session's
// negotiated features (MForward 4/4, MMonSubscribe 3/1, ...). An older
// version inside the compat range is refused with ceph.ErrMonMessageVersion even
// where the native decoder would admit it; a compat above the head, a
// truncated or trailing payload, or a segment the type does not carry is
// refused as malformed. Every encoder writes that version, and refuses with
// ceph.ErrMonMessageFeature a session whose features would make a pinned MON
// write another form (MOSDMap without PGID64, PGPOOL3 and OSDENC; MMDSMap
// without PGID64, MDSENC, MSG_ADDR2 and SERVER_NAUTILUS; MMonMap without
// MONENC and MSG_ADDR2, as is an MMonProbe carrying a MonMap; MMonJoin and
// MForward without SERVER_NAUTILUS).
//
// A message is bounded by MaxFrameSize, header included, before it
// is received; decoders bound every collection by the bytes left and a
// fixed entry cap, and nested messages (MForward, MRoute) are checked
// header, footer and segment by segment against the same limit. Encoders
// refuse, before anything is queued, a message whose frame would exceed
// MaxFrameSize.
//
// Content the library does not decode (monmap_bl, Paxos values,
// MMonSync chunks, election scoring and connection-tracker blobs, the
// nested message of MForward and MRoute, health_check_map_t, OSDMap,
// MDSMap, FSMap, MgrMap, ServiceMap and NVMeoF gateway maps, digests and
// the MGR report's PGMapDigest) is carried as the sender wrote it, and the
// consumer encodes what it supplies for the session's negotiated features
// (PeerIdentity.Features); the library never re-encodes it.
//
// The library never answers: probe replies, election acks, Paxos
// accepts, lease acks, sync chunks, MRoute replies, MAuthReply, map pushes,
// subscription acknowledgements and every command result are consumer
// calls of Peer.SendMessage. No dispatch guard (caps, epoch sanitizing,
// synchronizing state, stray-message dropping) runs in the library; the
// consumer applies the guard from the message, its session's identity and
// generation.
package mon
