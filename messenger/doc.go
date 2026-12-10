// Package messenger is the msgr2.1 engine of this module: the connecting
// handshake (Dial), the accepting one (Accept), the lossy Session and the
// lossless sessions (Lossless), with the frame transport of
// internal/transport beneath them.
//
// Scope. The package is public and supported for Ceph communication only.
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
// The outcomes it reports are shared by every package built on it:
// ErrClosed, ErrNotSent, ErrKeepaliveTimeout, ErrLimitExceeded and
// OutcomeUnknownError. ConnectionMode is the one connection mode type.
package messenger
