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
package messenger
