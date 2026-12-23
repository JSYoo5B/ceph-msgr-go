// Package messenger is the msgr2.1 engine of this module: the connecting
// handshake (Dial), the accepting one (Accept), the optionally resumable Session and the
// lossless sessions (Lossless), with the frame transport of
// internal/transport beneath them.
//
// The package is public and supported for Ceph communication only.
// Its shape is protocol-neutral: authentication is a plugin (Authenticator
// on the connecting side, Verifier on the accepting side), and the feature
// masks, identity checks and session policies of the Ceph roles are
// parameters (DialConfig, AcceptPolicy, LosslessConfig) that
// internal/policy supplies, with the CephX plugin over internal/cephx. The
// package has no independent oracle of its own: publishing it exposes the
// internal structure of this module rather than a separately verified
// protocol engine. Its evidence is its unit tests and the Ceph native rows
// that run through it; use outside Ceph is unverified and is not a support
// claim.
//
// Global sequences never wrap. A resumable Session refuses gaps because
// its requests depend on uninterrupted delivery. Link accepts forward jumps
// like native peers. After a restart or partial reset, a peer may retain
// an unacknowledged message numbered above the new receive sequence.
// Session retains request outcomes and cannot initiate a fresh identification
// after a reset. Either reset ends its resume attempt. Link owns both sides
// of connection races and can identify again after a partial reset, keeping
// outbound messages. A full reset discards them. These ownership differences
// require separate delivery loops around the shared handshake codecs.
//
// The outcomes it reports are shared by every package built on it:
// ErrClosed, ErrNotSent, ErrKeepaliveTimeout, ErrLimitExceeded and
// OutcomeUnknownError. ConnectionMode is the one connection mode type.
//
// # Lossless sessions
//
// Lossless msgr2.1 sessions between peers that may both connect (MON, OSD or MDS peers), and the server side of
// sessions only the peer connects (an MDS's CLIENT sessions). Native
// policies, from ceph/ceph/blob/v20.2.4/src/msg/Policy.h:
// lossless_peer_reuse (not lossy, not server, standby, resetcheck), given by
// ceph/ceph/blob/v20.2.4/src/ceph_mon.cc to MON peers; lossless_peer (the
// same without resetcheck, PeerNoReset), given by
// ceph/ceph/blob/v20.2.4/src/ceph_osd.cc to OSD peers on the cluster
// messenger and by ceph/ceph/blob/v20.2.4/src/ceph_mds.cc to MDS peers; and
// stateful_server (not lossy, server, standby, resetcheck,
// StatefulServer), given by ceph_mds.cc to CLIENT peers.
// The Go implementation is independent.
// Session behaviour was determined from Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1),
// ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc:
// _fault, requeue_sent, discard_requeued_up_to, reset_session,
// send_client_ident, send_reconnect, handle_session_reset,
// handle_session_retry, handle_session_retry_global, handle_wait,
// handle_reconnect_ok, handle_server_ident, handle_reconnect,
// handle_existing_connection, reuse_connection, send_server_ident and
// send_reconnect_ok.
//
// A Link is the session with one peer, found by the peer's msgr2 address
// (Decision: native looks connections up by the whole address vector; a
// MON's vector is fixed by its MonMap entry and its msgr2 entry names it).
// It outlives its transports. Session state, as native keeps it per
// connection: the client cookie (the connecting side's), the server cookie
// (the accepting side's, zero until SERVER_IDENT), the connect sequence, the
// peer's global sequence, the last received message sequence (in_seq) and
// the last sequence written (out_seq), the out queue and the written but
// unacknowledged messages (sent).
//
// Continuations, as native:
//
//   - A transport fault requeues the written, unacknowledged messages in
//     front of the queue with out_seq lowered by their count, so they are
//     written again with their sequences. With nothing queued the link goes
//     to standby and dials only when a message is queued; otherwise it dials
//     at once (connect_seq incremented from READY, or from a failed attempt
//     only when a server cookie exists), backing off from 0.2 s to 15 s
//     (ms_initial_backoff, ms_max_backoff), WAIT jumping to the maximum.
//   - The connecting side sends SESSION_RECONNECT when it holds a server
//     cookie and CLIENT_IDENT (generating a client cookie when it has none)
//     otherwise. It answers RETRY with connect_seq = peer's + 1,
//     RETRY_GLOBAL with a global sequence above the peer's, a full
//     SESSION_RESET by resetting the session (below) and a partial one by
//     clearing only the server cookie, connect_seq and in_seq, each with a
//     new frame on the same connection; WAIT and a failure back off and
//     dial again. RECONNECT_OK drops the requeued messages it acknowledges
//     and resumes; SERVER_IDENT establishes a session (flags 0 and a nonzero
//     server cookie are required: a lossy answer is refused).
//   - The accepting side decides SESSION_RECONNECT: full reset without a
//     live session, a reset when the client cookie differs (full with
//     resetcheck, partial without), partial reset when its own server
//     cookie is zero, RETRY_GLOBAL while replacing
//     or for a stale global sequence, RETRY for a stale connect sequence,
//     WAIT on an equal connect sequence when the peer's msgr2 address is
//     greater than this endpoint's, and otherwise RECONNECT_OK with in_seq,
//     dropping the requeued messages up to the peer's in_seq. It decides
//     CLIENT_IDENT: WAIT while replacing, a stale global sequence closed
//     without a frame (unless the peer clearly restarted: a different
//     client cookie while the session is neither ready nor in standby,
//     which resets the session under either policy), a restarted peer (a
//     different client cookie) resets the session with resetcheck and
//     otherwise keeps its queued and written messages, which are written
//     to the new peer instance (native reuse_connection and requeue_sent),
//     and a connection race while this side is
//     itself connecting is won by the side whose msgr2 address is smaller
//     (WAIT to the loser). An admitted CLIENT_IDENT is answered by
//     SERVER_IDENT with a new server cookie and in_seq zero; out_seq becomes
//     zero unless requeued messages remain, which keep their sequences.
//   - Resetting a session (full reset received, or a restarted peer)
//     discards every queued and written message and zeroes both cookies,
//     connect_seq, the peer global sequence, in_seq and out_seq.
//
// Native compares msgr2 addresses with memcmp of entity_addr_t; addrLess
// does the same for its Linux little-endian layout.
//
// Generations: a link's generation increases when it begins a new session:
// on a CLIENT_IDENT the accepting side admits, and on the connecting side
// when it first identifies or receives a SESSION_RESET. A resumption keeps
// it, and repeating an interrupted establishment does not begin another
// session. A Send names the generation it is for and is refused before any
// write when that is not the current one. The accepting side also records,
// in LinkIdentity.PeerRestarted, that the CLIENT_IDENT which began the
// current generation carried a client cookie different from the one of the
// session it replaced: a restarted peer instance. The message envelope
// carries no cookie, so nothing attributes a message to a peer instance.
//
// Send outcomes: a message is queued, then written (from the moment its
// write starts, which is conservative: a frame whose write failed before
// any byte is still written), then acknowledged when an ACK or a message's
// ack sequence covers it. A resumption or partial reset, and without
// resetcheck a peer restart, carries queued and written messages under
// their handles into the session that follows; the generations a message
// was written in are recorded (Outbound.WrittenIn), and an acknowledgement
// names the generation whose peer instance gave it
// (Outbound.AcknowledgedIn): a write in an earlier generation stays
// uncertain, because a previous peer instance may have received it. A
// session reset or Close finishes never-written messages as not sent
// (ErrNotSent) and written ones as uncertain (*OutcomeUnknownError): the
// peer may have received them.
//
// Inbound messages are kept in order, bounded in count and bytes; a
// sequence gap is accepted. A sequence at or below in_seq (one written again after a resumption) is
// acknowledged and not delivered twice. Overflow closes the link with
// ErrLinkOverflow after the messages already accepted, and so does a frame
// larger than MessageLimit, which the reader refuses before reading it
// (native has no such bound; faulting instead would resume the session and
// the peer would write the same unacknowledged frame again). A message that
// LosslessConfig.Decode refuses is neither acknowledged nor delivered and
// closes the link with ErrLinkMessageRefused (native faults the
// connection instead, and its peer would write the same message again).
// Messages received before a reset stay deliverable with their generation
// (native discards its dispatch queue on reset_session; here they were
// already handed over).
//
// Server side (StatefulServer), as native policy.server: the link never
// connects. A fault requeues the written, unacknowledged messages and goes
// to standby even with messages queued (native _fault), and a Send in
// standby only queues; the queue is written once the peer's
// SESSION_RECONNECT or CLIENT_IDENT continues the session. A reconnect with
// an equal connect sequence is never answered with WAIT, and a connection
// race is always won by the incoming connection (native handle_reconnect and
// handle_existing_connection test policy.server). Dial is refused.
//
// Stricter than native: an authentication refusal (AUTH_BAD_METHOD), an
// IDENT_MISSING_FEATURES answer, a lossy SERVER_IDENT or a feature mismatch
// closes the link instead of retrying forever. Under BoundServer an accepted
// connection that would continue a link whose current session was accepted
// must authenticate the entity and global ID of that session; native looks
// sessions up by the address vector alone.
//
// # Accepting connections
//
// Accepting msgr2.1 handshake of a daemon role.
//
// Accept implements the server handshake independently in Go.
// Protocol behaviour was determined from Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1),
// the accepting path of ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc
// (_handle_peer_banner_payload, handle_hello, handle_auth_request,
// _handle_auth_request, finish_auth, handle_auth_signature,
// handle_compression_request, handle_client_ident, handle_reconnect and
// send_server_ident) for both stateless and lossless sessions. A stateless
// server uses the policy that src/mgr/DaemonServer.cc gives OSD peers of a MGR
// (Policy::stateless_server(CEPH_FEATURE_SERVER_LUMINOUS)) and, by default,
// its clients (Policy::stateless_server(0)); each admitted peer type has its
// own required mask.
//
// Frame order on the accepting side: banner out, peer banner in, HELLO out
// (this entity type and the peer's socket address, type msgr2, nonce 0),
// peer HELLO in, AUTH_REQUEST in, AUTH_REPLY_MORE out and AUTH_REQUEST_MORE
// in (the verifier's rounds, a challenge for CephX), AUTH_DONE out (the
// authenticated global ID, the selected mode, the verifier's reply), the
// secure frame mode installed in
// the accepting direction (read nonce from bytes 28..40 of the connection
// secret, write nonce from 16..28), AUTH_SIGNATURE out over the received
// transcript and in over the sent one, COMPRESSION_REQUEST in and
// COMPRESSION_DONE out when the peer banner offers compression,
// CLIENT_IDENT in and SERVER_IDENT out for new sessions.
// A lossless peer can instead send SESSION_RECONNECT to resume. Every byte from the banners through
// AUTH_DONE is recorded, within 1 MiB per direction, for the signatures.
//
// Refusals: a method other than the verifier's or a peer offering no mode
// this acceptor allows gets AUTH_BAD_METHOD with -EOPNOTSUPP, a verifier's
// refusal (AuthRefusal) AUTH_BAD_METHOD with its code (both with the
// verifier's method and the one allowed mode), a CLIENT_IDENT lacking a required feature
// IDENT_MISSING_FEATURES with the missing mask, and SESSION_RECONNECT, which
// a lossy server never resumes, SESSION_RESET with full reset. Native code
// writes each of these and returns to reading; so does Accept, which then
// ends the handshake with that refusal when the peer closes, sends anything
// else or the deadline passes. A CLIENT_IDENT without addresses or whose
// target is not one of this acceptor's addresses ends the handshake without
// a frame, as native does.
//
// Compression defaults to off. DialConfig and LosslessConfig specify the
// ordered offer. AcceptPolicy lists permitted methods per peer type. In CRC
// mode the first offered method on that list wins. Secure mode declines.
// The uncompressed COMPRESSION_DONE precedes the switch in both directions.
// Each new transport negotiates independently, even on lossless resume.
//
// Stricter than native, for identity binding: the peer's HELLO entity type
// must be an admitted peer type, the policy's CheckIdentity decides what the
// HELLO type, the authenticated entity and the CLIENT_IDENT numeric ID must
// agree on (internal/policy binds them for the Ceph roles), and a
// CLIENT_IDENT requiring a feature this acceptor does not
// support is refused without a frame (native ignores the peer's required
// mask). The caller's authorization runs last, before SERVER_IDENT; a denial
// ends the handshake without a frame. No transport is published before
// SERVER_IDENT is written for a new session.
package messenger
