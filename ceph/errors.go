package ceph

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ErrFeatures means a peer requires Messenger features this side does not
// support, or a selected option or operation needs a Messenger feature or
// encoding the library does not implement or the peer did not negotiate.
var ErrFeatures = errors.New("ceph messenger: unsupported required features")

// ErrMonAuthBusy, returned by a MON role's KeyServer.StartSession
// (daemon/mon), refuses a client with -EBUSY: the auth service is not ready
// or no global ID is available.
var ErrMonAuthBusy = errors.New("cephx: MON auth service not ready or no global ID available")

// ErrMonMessageVersion refuses a MON-role message header other than the one
// a pinned encoder writes for the session (an older version inside the
// compat range included). It wraps wire.ErrVersion.
var ErrMonMessageVersion = fmt.Errorf("%w: MON-role message header not admitted", wire.ErrVersion)

// ErrMonMessageContent refuses MON-role message content a pinned encoder
// could not have produced: keys out of order or repeated, a malformed raw
// structure, inconsistent nested lengths, or a field out of its wire range.
var ErrMonMessageContent = errors.New("ceph messenger: invalid MON-role message content")

// ErrMonMessageFeature refuses a MON-role message encoding the session's
// negotiated features do not select (the pinned encoder would write another
// form).
var ErrMonMessageFeature = errors.New("ceph messenger: session features do not select this MON-role message encoding")

// ErrAuthentication means a local authentication check failed on a
// connection: a secure frame or the AUTH_SIGNATURE exchange did not
// authenticate, or the peer authenticated an identity, FSID or address other
// than the one the session was opened for. It is not a server rejection,
// which is an AuthenticationError.
var ErrAuthentication = errors.New("ceph messenger: frame authentication failed")

// ErrIntegrity means a CephX ciphertext failed its integrity check: the key
// does not decrypt it, or it was altered.
var ErrIntegrity = errors.New("cephx: ciphertext integrity check failed")

// ErrTicket means a CephX ticket the session needs is missing, expired or
// malformed, or may predate the auth epoch's key refresh on a MON.
var ErrTicket = errors.New("cephx: missing, expired or malformed ticket")

// ErrTicketIssue refuses CephX ticket material that cannot be issued: an
// invalid key, a lifetime outside utime_t or caps beyond their bound.
var ErrTicketIssue = errors.New("cephx: ticket cannot be issued")

// ErrRotating marks a rotating-secret reply that is not a
// CEPHX_GET_ROTATING_KEY response or whose encrypted set does not decode.
var ErrRotating = errors.New("cephx: invalid rotating secrets reply")

// ErrMonPeerSecret refuses a MON-role authorizer secret that cannot seal a
// ticket.
var ErrMonPeerSecret = errors.New("cephx: invalid MON-role authorizer secret")

// ErrFSIDMismatch means an authenticated monitor advertised a cluster
// FSID different from the expected one.
var ErrFSIDMismatch = errors.New("ceph: monitor FSID mismatch")

// ErrRelease indicates that the MonMap minimum monitor release is below
// the role's admission threshold (17 for clients, 20 for daemons), or that a
// selected option or operation needs a later release than the peer has.
var ErrRelease = errors.New("ceph: peer release is too old")

// ErrDaemonClientContent refuses daemon content the pinned encoder could not
// have written: a malformed raw structure, subscription names that are empty
// or repeated, too many entries, or a frame over the limit. Nothing was sent.
var ErrDaemonClientContent = errors.New("ceph messenger: invalid daemon MGR or subscription content")
