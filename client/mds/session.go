package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"

	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

var (
	// ErrSessionNotOpen rejects operations before OPEN or during shutdown.
	ErrSessionNotOpen = errors.New("ceph: MDS session is not open")
	// ErrSessionExists rejects a second session on one connection.
	ErrSessionExists = errors.New("ceph: MDS connection already owns a CephFS session")
	// ErrSessionActive refuses a second connection or session at an MDS
	// address where this client's CephFS session is active or was never
	// confirmed closed. The MDS binds sessions to the client GlobalID, so a new
	// connection to that address would take over the remote session. A Lost
	// session is reattached only by ReconnectSession on a new connection to
	// a new incarnation (another address) of the same rank. The unresolved
	// address remains refused for the lifetime of the control.Client, even
	// after that reconnect. Dial a new control.Client to reuse the address.
	ErrSessionActive = errors.New("ceph: this client has an active or unconfirmed CephFS session at that MDS address")
	// ErrSessionClosed reports a confirmed MDS close.
	ErrSessionClosed = errors.New("ceph: MDS closed the CephFS session")
	// ErrSessionOverflow reports loss due to a full event queue.
	ErrSessionOverflow = errors.New("ceph: CephFS session event queue overflow")
)

// SessionRejectedError is an explicit MDS REJECT. Reason is the raw
// error_string metadata ("" when absent); Blocklisted reports the
// SESSION_BLOCKLISTED flag. Required-feature, filesystem-capability, root
// claim, refused-session and blocklist refusals all arrive this way.
type SessionRejectedError struct {
	Reason      string
	Flags       uint32
	Blocklisted bool
	Metadata    map[string]string
}

func (e *SessionRejectedError) Error() string {
	return fmt.Sprintf("ceph: MDS rejected the CephFS session: %q", e.Reason)
}

// SessionState is the local view of one CephFS session.
type SessionState uint8

const (
	// SessionOpening awaits OPEN.
	SessionOpening SessionState = iota + 1
	// SessionOpen has received OPEN.
	SessionOpen
	// SessionStale requires renewal after STALE.
	SessionStale
	// SessionClosing awaits CLOSE.
	SessionClosing
	// Terminal states. Closed and Rejected are confirmed by the MDS. Lost means
	// the connection's Messenger session ended first (see Connection: a
	// transport fault that resumes is not a loss). A native eviction, or the
	// autoclose eviction of an expired session, ends the transport and so
	// reports Lost, not Closed. The remote session may remain open until the
	// MDS times it out (stale, then autoclose eviction, usually blocklisting).
	// SessionClosed records a confirmed close.
	SessionClosed
	// SessionRejected records an explicit refusal.
	SessionRejected
	// SessionLost leaves remote closure uncertain.
	SessionLost
)

func (s SessionState) terminal() bool { return s >= SessionClosed }

// admit snapshots OPEN metadata for an operation. The caller may read
// its slices after unlocking but must not mutate or expose them.
func (s *Session) admit(allowed ...SessionState) (SessionOpenInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.admitLocked(allowed...); err != nil {
		return SessionOpenInfo{}, err
	}
	return s.open, nil
}

// admitLocked preserves a terminal cause ahead of a local state refusal.
func (s *Session) admitLocked(allowed ...SessionState) error {
	if s.state.terminal() {
		return s.err
	}
	if !slices.Contains(allowed, s.state) {
		return ErrSessionNotOpen
	}
	return nil
}

// SessionClientFeatures is the CephFS client feature bitset a session
// declares without EnableCephFS: bits 0-8 and 10 (raw little-endian
// feature_bitset_t).
func SessionClientFeatures() []byte { return slices.Clone(mdsproto.ClientFeatures) }

// CephFSClientFeatures is the default EnableCephFS declaration:
// bits 0-10, 12, 13, 15 and 18-20 (0x1cb7ff in native `session ls`). DELEG_INO
// (13) selects the openc_response_t reply and enables caller-directed ASYNC
// CREATE and UNLINK through Session.Submit.
func CephFSClientFeatures() []byte { return slices.Clone(mdsproto.CephFSClientFeatures) }

// CephFSCharmapClientFeatures is the base bitset an EnableCephFS session
// declares with EnableCephFSCharmap: CephFSClientFeatures plus CHARMAP
// (22), 0x5cb7ff in native `session ls`.
func CephFSCharmapClientFeatures() []byte {
	return slices.Clone(mdsproto.CephFSCharmapClientFeatures)
}

// ClientFeatures returns the base REQUEST_OPEN bitset. SessionOptions.EnableMetrics
// adds METRIC_COLLECT and the supported metric specification for that session.
func ClientFeatures(owner *control.Client) []byte {
	return slices.Clone(refOf(owner).mdsClientFeatures())
}

func (c *clientRef) mdsClientFeatures() []byte {
	switch {
	case c.options.EnableCephFSCharmap:
		return mdsproto.CephFSCharmapClientFeatures
	case c.options.EnableCephFS:
		return mdsproto.CephFSClientFeatures
	}
	return mdsproto.ClientFeatures
}

// FeatureBitsetHas tests one bit in a raw feature_bitset_t byte image, such
// as SessionOpenInfo.SupportedFeatures or MDSMap.RequiredClientFeatures.
func FeatureBitsetHas(raw []byte, bit uint) bool { return mdsproto.FeatureBitsetHas(raw, bit) }

// SessionOpenInfo preserves the server OPEN reply. CapAuths is nil when the
// reply carries no list of grants, as from a Quincy MDS. It is empty when the
// MDS sent an empty list.
type SessionOpenInfo struct {
	Sequence          uint64
	SupportedFeatures []byte
	MetricFlags       []byte
	Flags             uint32
	Metadata          map[string]string
	CapAuths          []cephmds.CapAuth
}

// SessionOptions configures OpenSession and ReconnectSession.
type SessionOptions struct {
	// EnableMetrics opts an EnableCephFS rank-zero session into explicit
	// SendMetrics calls. No collection or periodic send is started.
	// ReconnectSession inherits the original choice.
	EnableMetrics bool
	// OpenSession sends Metadata unchanged. The MDS interprets some
	// keys: "root" is a claimed mount root checked against MDS caps and "uuid"
	// is refused when another session already uses it. ReconnectSession ignores Metadata.
	Metadata map[string]string
	// RenewInterval is required. While the session is open or stale the
	// library sends REQUEST_RENEWCAPS on this period (and once immediately
	// after OPEN or STALE, as the native client does). Pick it below the
	// MDSMap session_timeout; the library has no map of its own.
	RenewInterval time.Duration
	// MaxEvents bounds the FIFO of unsolicited session events. Zero means 64.
	// Overflow fails the MDS connection: events are never dropped.
	MaxEvents int
}

// SessionEvent is one unsolicited MDS message after OPEN. Type is the raw
// Messenger type. For MClientSession (22) it is a duplicate OPEN, STALE,
// RECALL_STATE, FLUSHMSG or FORCE_RO with Op as the raw wire value. With
// EnableCephFS it can also be a counted push: Caps (0x310, Transaction is the
// flush TID of FLUSH_ACK), Lease (0x311), Snap (0x312) or Quota (0x314).
type SessionEvent struct {
	// Arrival orders every reply, push and session event of this session in
	// receive order (shared with Reply.Arrival), with gaps for internally handled messages.
	Arrival            uint64
	Type               uint16
	Transaction        uint64
	Caps               *cephmds.Caps
	Lease              *cephmds.Lease
	Snap               *cephmds.Snap
	Quota              *cephmds.Quota
	Op                 uint32
	Sequence           uint64
	MaxCaps, MaxLeases uint32
	Flags              uint32
	Metadata           map[string]string
	SupportedFeatures  []byte
	Received           time.Time
}

// SessionRenewal reports one acknowledged REQUEST_RENEWCAPS. Requested is
// the local send time; native clients extend their capability TTL from it by
// the MDSMap session_timeout when the matching RENEWCAPS reply arrives.
type SessionRenewal struct {
	Sequence             uint64
	Requested, Confirmed time.Time
}

// SessionStatus is a copy of local session state. Generation counts
// OpenSession and ReconnectSession calls of this control.Client. PushSequence counts
// the capability, lease, snapshot and quota messages the MDS sequences
// against REQUEST_CLOSE (EnableCephFS only; zero otherwise).
type SessionStatus struct {
	State                                      SessionState
	Generation, ConnectionGeneration, GlobalID uint64
	Target                                     Target
	PushSequence, RenewSequence                uint64
	ReconnectedFrom                            uint64
	LastRenewal                                SessionRenewal
	Open                                       SessionOpenInfo
	ReadOnly                                   bool
	Err                                        error
}

// Session is one CephFS client session on a Connection: open, renew,
// close and session events, plus (with EnableCephFS) metadata requests, MDS
// pushes, explicit capability/lease answers and reconnect. The library keeps
// no inode, capability or cache state of its own. control.Client.Close performs no
// graceful CephFS close: an unresolved remote session is evicted by the MDS
// after session_autoclose and, with the default
// mds_session_blocklist_on_timeout, its address is blocklisted
// (Server::find_idle_sessions).
type Session struct {
	metrics       bool
	conn          *Connection
	generation    uint64
	renewInterval time.Duration
	maxEvents     int
	renewNow      chan struct{}
	closeNow      chan struct{}
	done          chan struct{}

	mu           sync.Mutex
	state        SessionState
	err          error
	changed      chan struct{}
	open         SessionOpenInfo
	opened       bool // A close can start before the first OPEN.
	push         uint64
	extendedCaps bool
	noFscrypt    bool // The OPEN came from an MDS that does not read fscrypt fields.
	renewSeq     uint64
	renewSent    map[uint64]time.Time
	renewal      SessionRenewal
	readOnly     bool
	events       []SessionEvent
	closeSent    bool
	// queued records that an opening message entered the ordered writer; from then on
	// the MDS may hold the session even if the transport ends.
	queued    bool
	admitting bool
	// requests tracks submitted CephFS metadata requests by TID.
	requests map[uint64]*RequestCall
	// requestAdmission serializes metadata request and REQUEST_CLOSE queue
	// admission without holding mu across transport backpressure. Initialized
	// lazily under mu so the zero value also works for synthetic sessions.
	requestAdmission chan struct{}
	// reconnectFrom is the generation of the Lost session this one
	// reconnects (zero for a fresh REQUEST_OPEN).
	reconnectFrom uint64
	// arrival numbers dispatched replies, pushes and session messages.
	arrival uint64
	// uuid is the client metadata "uuid" this session opened with, which
	// Reclaim refuses to target; reclaim holds the one pending reclaim wait.
	uuid    string
	reclaim chan cephmds.ReclaimReply
	// reclaimUncertain is set when a reply may be late or duplicated. The
	// reply carries no request identity, so a late one could not be told from
	// the answer to a new reclaim; further reclaims on this session are refused.
	reclaimUncertain bool
}

// WaitOpen waits for admission even if Close starts first. It returns the OPEN reply,
// or the terminal cause. Its ctx bounds only this local wait.
func (s *Session) WaitOpen(ctx context.Context) (SessionOpenInfo, error) {
	for {
		s.mu.Lock()
		state, opened, err, changed, open := s.state, s.opened, s.err, s.changed, cloneOpenInfo(s.open)
		s.mu.Unlock()
		if state.terminal() {
			return SessionOpenInfo{}, err
		}
		if opened {
			return open, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return SessionOpenInfo{}, ctx.Err()
		}
	}
}

// Done closes when the session reaches a terminal state.
func (s *Session) Done() <-chan struct{} { return s.done }

// Err returns the terminal cause, or nil while the session is live. A
// confirmed Close leaves ErrSessionClosed.
func (s *Session) Err() error { s.mu.Lock(); defer s.mu.Unlock(); return s.err }

// Status returns a snapshot of the session state, sequences, open reply and
// terminal cause.
func (s *Session) Status() SessionStatus {
	m := s.conn
	s.mu.Lock()
	defer s.mu.Unlock()
	return SessionStatus{State: s.state, Generation: s.generation, ConnectionGeneration: m.generation, GlobalID: m.globalID, Target: m.target,
		PushSequence: s.push, RenewSequence: s.renewSeq, ReconnectedFrom: s.reconnectFrom, LastRenewal: s.renewal, Open: cloneOpenInfo(s.open), ReadOnly: s.readOnly, Err: s.err}
}

// Next returns the oldest unsolicited session event. Accepted events remain
// readable after the session ends; then Next returns the terminal cause.
// ctx bounds only this wait. A FLUSHMSG event must be answered with
// AcknowledgeFlush once the caller has sent its capability releases.
func (s *Session) Next(ctx context.Context) (SessionEvent, error) {
	return client.NextSessionItem(ctx, &s.mu, func() (SessionEvent, bool, <-chan struct{}, error) {
		if len(s.events) != 0 {
			event := s.events[0]
			s.events[0] = SessionEvent{}
			s.events = s.events[1:]
			return event, true, nil, nil
		}
		if s.state.terminal() {
			return SessionEvent{}, false, nil, s.err
		}
		return SessionEvent{}, false, s.changed, nil
	})
}

func cloneOpenInfo(in SessionOpenInfo) SessionOpenInfo {
	out := in
	out.SupportedFeatures, out.MetricFlags, out.Metadata = slices.Clone(in.SupportedFeatures), slices.Clone(in.MetricFlags), maps.Clone(in.Metadata)
	out.CapAuths = copyCapAuths(in.CapAuths)
	return out
}
