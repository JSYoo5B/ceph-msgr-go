package presence

import (
	"context"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
)

// ManagerDial identifies a MGR by its SERVER_IDENT global ID and ordered
// msgr2 addresses. OSD, MDS and MGR use their own tickets and require a nonzero ID.
// Only MON uses SecretID, Secret, Caps and TTL to issue a ticket and allows
// a zero ID to omit the identity check. A zero TTL selects one hour.
// DialManager returns ceph/mgr.ErrNoMsgr2Address if none uses msgr2.
type ManagerDial struct {
	GlobalID  uint64
	Addresses []ceph.Address
	SecretID  uint64
	Secret    ceph.Key
	Caps      PeerCaps
	TTL       time.Duration
}

// ManagerOpen supplies native configuration for a daemon opening its MGR
// session. SendOpen copies both blobs and retains neither slice.
type ManagerOpen struct {
	Config, ConfigDefaults []byte
}

// Manager is an admitted daemon-to-MGR connection. Methods are safe for
// concurrent use. The daemon closes it on shutdown or failure. Refusals
// before writing wrap messenger.ErrNotSent and the cause.
type Manager[T any] interface {
	// Generation is the daemon's local dial count. OSD shares this
	// counter with dialed heartbeat sessions.
	Generation() uint64
	// ManagerGlobalID is the MGR global ID SERVER_IDENT named.
	ManagerGlobalID() uint64
	// Endpoint is the dialed MGR address.
	Endpoint() string
	// Features are the session's negotiated features.
	Features() uint64
	// Done is closed once the session has ended; Err is then its cause.
	Done() <-chan struct{}
	// Err returns the session's terminal cause, or nil while it is live.
	Err() error
	// Next returns the oldest undelivered inbound message (Peer is MGR). After
	// the session ended and its queue drained it returns the role's ErrPeerExpired with
	// the cause. ctx bounds only this wait.
	Next(ctx context.Context) (T, error)
	// Close ends the session and joins its workers.
	Close() error
	// SendOpen sends MMgrOpen 3/1 as the daemon does: daemon name the
	// configured daemon name, no service, with the consumer's config and
	// config-defaults blobs.
	SendOpen(ctx context.Context, open ManagerOpen) error
	// SendReport sends MMgrReport 9/1. Packed must encode exactly the
	// counters remaining after declarations and withdrawals, in path order.
	// A stock MGR decodes Packed in its dispatcher without catching decode
	// errors. Malformed data, including an empty Packed, can abort the MGR.
	// A schema refusal wraps ceph.ErrDaemonClientContent before transmission.
	// A stock MGR keeps the first type declared for each path by any daemon.
	// SendReport does not detect redeclaring a known path with another
	// type, including paths first declared by another daemon.
	// The schema advances on a completed write or messenger.OutcomeUnknownError.
	// Other failures leave it unchanged. If ctx ends while waiting for a
	// prior report, the error wraps messenger.ErrNotSent and ctx.Err().
	SendReport(ctx context.Context, r cephmgr.MgrDaemonReport) error
}
