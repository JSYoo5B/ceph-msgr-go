package mds

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/payload"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

var (
	// ErrCephFSDisabled refuses CephFS metadata operations on a client
	// without control.Options.EnableCephFS.
	ErrCephFSDisabled = errors.New("ceph: CephFS metadata operations require EnableCephFS")
	// ErrRequestFeatures refuses requests when the MDS's OPEN did not
	// advertise the CephFS features this request/reply codec requires.
	ErrRequestFeatures = errors.New("ceph: MDS does not advertise the required CephFS request features")
	// ErrReclaimUnsupported refuses a reclaim when the MDS's OPEN did not
	// advertise RECLAIM_CLIENT.
	ErrReclaimUnsupported = errors.New("ceph: MDS does not advertise RECLAIM_CLIENT")
	// ErrReclaimSelf refuses reclaiming this session's own uuid.
	ErrReclaimSelf = errors.New("ceph: a session cannot reclaim its own uuid")
	// ErrReclaimUncertain refuses a reclaim on a session whose earlier reclaim
	// ended without its reply or returned -EPERM. A late or duplicate reply
	// has no request identity to distinguish it from a new answer. Open a new
	// session instead.
	ErrReclaimUncertain = errors.New("ceph: an earlier MDS reclaim on this session has an unknown outcome")
	// ErrReclaimPending refuses a second concurrent reclaim on a session.
	ErrReclaimPending = errors.New("ceph: an MDS reclaim is already pending on this session")
)

// RequestForwardedError completes a request the MDS forwarded to another
// rank. The library does not resend: the caller chooses whether to submit
// the request to DestinationMDS with Forward attempts recorded.
type RequestForwardedError struct {
	// Arrival orders the forward among the session's replies and pushes.
	Arrival        uint64
	Transaction    uint64
	DestinationMDS int32
	Forward        int32
	MustResend     bool
}

func (e *RequestForwardedError) Error() string {
	return fmt.Sprintf("ceph: MDS forwarded request %d to mds.%d (forward %d)", e.Transaction, e.DestinationMDS, e.Forward)
}

// Request is one raw MClientRequest. Args is the packed op-specific
// ceph_mds_request_args union, prepared by the caller. Retry and Forward are
// the attempt counters the caller wants to report. Resubmission is always a
// caller decision: ResubmitForwarded and ReconnectSession keep the original
// TID, while a new Submit gets a new one.
// Stamp zero selects the local send time. Neither cephmds.OpGetVxattr nor
// cephmds.OpFileBlockdiff requires the client to declare the feature. To
// follow the native client, check ceph.CephFSFeatureOpGetVxattr or
// ceph.CephFSFeatureBlockdiff in the OPEN reply's SupportedFeatures before
// submitting the corresponding operation. Submit refuses FILE_BLOCKDIFF
// with ceph.ErrRelease when the minimum MON release is below Squid. The
// caller decodes Extra.
//
// FscryptAuth and FscryptFile need Reef. On a Quincy cluster or MDS Submit
// refuses them with ceph.ErrRelease, because that MDS would ignore them. The
// same holds for a SETATTR whose mask in Args selects either attribute, even if
// its field is empty: Reef would clear the attribute. ResubmitForwarded checks
// the destination in the same way.
//
// Set OwnerUID and OwnerGID explicitly when creating an inode. The MDS
// uses these fields independently of CallerUID and CallerGID, except that
// a setgid parent supplies the group. Leaving OwnerUID zero selects root.
// Do not use 2^32-1 for either owner ID. The MDS asserts when it uses that
// value (Ceph v20.2.4 src/mds/Server.cc).
type Request struct {
	Op                   uint32
	Flags                uint32
	MDSMapEpoch          uint32
	Retry, Forward       uint32
	CallerUID, CallerGID uint32
	OwnerUID, OwnerGID   uint32
	GIDs                 []uint64
	Args                 [cephmds.RequestArgsBytes]byte
	Path, Path2          cephmds.FilePath
	Releases             []cephmds.RequestRelease
	AlternateName        []byte
	FscryptAuth          []byte
	FscryptFile          []byte
	Stamp                cephmds.Time
	// Data is the data segment: a setxattr value or a create's encoded
	// xattr map. It is copied before Submit returns.
	Data []byte
	// Ino and Delegation are required together only for an ASYNC CREATE.
	// Choose one unused inode from the first successful CREATE reply of
	// Delegation on this session. Submit checks membership, not uniqueness.
	Ino        uint64
	Delegation *RequestCall
}

// Reply is one MClientReply. Result is the signed wire code (Linux
// numbering); Trace, Extra and SnapTrace are raw blobs, decodable with the
// Decode* methods. Unsafe replies precede safe completion of the same request.
// Safe completion of in-memory operations such as SETFILELOCK does not imply
// journal durability. Op is the MDS's: a retried MKNOD, MKDIR or SYMLINK already in
// the MDS's completed-request record can be answered as LOOKUP or GETATTR.
type Reply struct {
	// Arrival orders this reply among the session's replies, pushes and
	// session events in receive order (see SessionEvent.Arrival).
	Arrival                  uint64
	Transaction              uint64
	Op                       uint32
	Result                   int32
	MDSMapEpoch              uint32
	Safe, IsDentry, IsTarget bool
	Trace, Extra, SnapTrace  []byte
	Received                 time.Time
}

// DecodeTrace decodes the reply's trace using IsDentry and IsTarget to
// select the records present on the wire.
func (r Reply) DecodeTrace() (cephmds.Trace, error) {
	return mdsproto.DecodeTrace(r.Trace, mdsproto.TraceShape{Dentry: r.IsDentry, Target: r.IsTarget})
}

// DecodeReaddir decodes the Extra blob of a successful readdir reply.
func (r Reply) DecodeReaddir() (cephmds.Readdir, error) { return mdsproto.DecodeReaddir(r.Extra) }

// DecodeCreateExtra decodes the Extra blob of a reply to an inode-creating
// request: a CREATE reply, or a completed-request reply answered from the
// MDS's record. The MDS chooses the form per reply: the bare created inode,
// or openc_response_t (Delegation true) when mds_allow_async_dirops is set
// and the session declared DELEG_INO. Delegated ranges are raw server grants
// for asynchronous creates. The caller allocates from them and must discard
// unused ranges at session end, including loss. Other replies carry no
// created inode and fail to decode. So does the reply of a Quincy MDS to a
// retried CREATE that it had already completed: only the trace names the inode.
func (r Reply) DecodeCreateExtra() (cephmds.CreateExtra, error) {
	return mdsproto.DecodeCreateExtra(r.Extra)
}

// DecodeSnapTrace decodes the snapshot realm records in the reply's SnapTrace.
func (r Reply) DecodeSnapTrace() ([]cephmds.SnapRealm, error) {
	return mdsproto.DecodeSnapTrace(r.SnapTrace)
}

// DecodeSnapTrace decodes a SnapRealmInfoNew snap trace blob, such as
// Snap.Trace or Caps.SnapTrace from a push.
func DecodeSnapTrace(raw []byte) ([]cephmds.SnapRealm, error) { return mdsproto.DecodeSnapTrace(raw) }

// DecodeOptionalMetadata decodes an InodeStat optional-metadata blob
// (InodeStat.OptionalMetadata).
func DecodeOptionalMetadata(raw []byte) (cephmds.OptionalMetadata, error) {
	return mdsproto.DecodeOptionalMetadata(raw)
}

// DecodeXattrs decodes an InodeStat xattr blob into name→value.
func DecodeXattrs(raw []byte) (map[string][]byte, error) { return mdsproto.DecodeXattrs(raw) }

// RequestCall tracks one submitted request until its safe reply, a
// forward, or the end of the session. It holds one MaxInFlight slot until
// then; abandoning the local wait does not release it early.
// A safe reply drops the request snapshot. A forwarded or uncertain
// call keeps it for explicit resubmission. Each successful wait returns
// private copies of the reply blobs, independent of later waits.
type RequestCall struct {
	session     *Session
	transaction uint64
	op          uint32
	submitted   time.Time
	// request keeps the submitted request (stamp fixed) so the caller can
	// explicitly resubmit it with the same TID after an MDS reconnect.
	request Request
	charge  *payload.Lease
	// forwarded marks a forwarded call already resubmitted (session.mu).
	forwarded bool
	// guarded by session.mu
	first, safe *Reply
	err         error
	resolved    bool
}

// Transaction returns the client transaction ID (TID) assigned at Submit.
func (call *RequestCall) Transaction() uint64 { return call.transaction }

// Wait returns the first reply (unsafe or safe). A forward returns
// *RequestForwardedError; a session that ends first returns its cause
// wrapped in messenger.OutcomeUnknownError. ctx bounds only this local wait.
func (call *RequestCall) Wait(ctx context.Context) (Reply, error) {
	return call.wait(ctx, false)
}

// WaitSafe returns the safe reply. If the session ends after an unsafe reply
// the journaled outcome is unknown and a messenger.OutcomeUnknownError is returned.
func (call *RequestCall) WaitSafe(ctx context.Context) (Reply, error) {
	return call.wait(ctx, true)
}

func (call *RequestCall) wait(ctx context.Context, safe bool) (Reply, error) {
	s := call.session
	for {
		s.mu.Lock()
		reply, err, resolved, changed := call.first, call.err, call.resolved, s.changed
		if safe {
			reply = call.safe
		}
		s.mu.Unlock()
		if reply != nil {
			return cloneReply(*reply), nil
		}
		if resolved {
			return Reply{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return Reply{}, ctx.Err()
		}
	}
}

func cloneReply(r Reply) Reply {
	r.Trace, r.Extra, r.SnapTrace = slices.Clone(r.Trace), slices.Clone(r.Extra), slices.Clone(r.SnapTrace)
	return r
}

// Submit queues one metadata request on an open (or stale) session. ctx
// governs slot admission and write admission only; once Submit returns, the
// request is ordered for transmission. Keep all request slices unchanged
// until Submit returns. They may then be reused even if the writer is
// still active or the call later requires explicit resubmission.
// WANT_DENTRY is optional. REPLAY is
// reserved for reconnect. All requests require REPLY_ENCODING, 32-bit
// retry/forward, new snaprealm info and owner UID/GID support.
//
// ASYNC requires an open, writable session advertising DELEG_INO. Only
// CREATE takes a delegated Ino. Before relying on local completion the
// caller must hold FILE_EXCL and DIR_CREATE for CREATE or DIR_UNLINK for
// UNLINK on the authoritative directory. Wire acceptance confers no such
// rights. Without them wait for the reply before updating the namespace.
// The caller owns cap and dentry validity,
// allocation without reuse, speculative namespace changes and reconciliation
// after late errors or loss. Only ReconnectSession can resend an outstanding
// ASYNC request with the same TID, never a fresh allocation from a lost grant.
func (s *Session) Submit(ctx context.Context, request Request) (*RequestCall, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.conn.client.options.EnableCephFS {
		return nil, ErrCephFSDisabled
	}
	if request.Flags&^(cephmds.RequestFlagWantDentry|cephmds.RequestFlagAsync) != 0 {
		return nil, errors.New("ceph: unsupported MDS request flags")
	}
	s.mu.Lock()
	state, terminal, features := s.state, s.err, s.open.SupportedFeatures
	s.mu.Unlock()
	if state.terminal() {
		return nil, terminal
	}
	if state != SessionOpen && state != SessionStale {
		return nil, ErrSessionNotOpen
	}
	if err := requestFeatures(features); err != nil {
		return nil, err
	}
	if err := s.checkDirectoryRequest(request); err != nil {
		return nil, err
	}
	// Bound both the snapshot and the encoded front before copying inputs.
	if requestFrameBytes(request) > uint64(s.conn.client.options.MaxFrameSize) {
		return nil, fmt.Errorf("ceph: MDS request exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	request.Delegation = nil // Do not retain chains of completed grant calls.
	charge, err := s.reserveRequest(ctx, request)
	if err != nil {
		return nil, err
	}
	if err := s.acquireSlot(ctx); err != nil {
		charge.Release()
		return nil, err
	}
	transaction, err := s.conn.client.nextMDSTransaction()
	if err != nil {
		s.conn.client.core.ReleaseCall()
		charge.Release()
		return nil, err
	}
	return s.submitCharged(ctx, request, features, transaction, charge)
}

func (s *Session) reserveRequest(ctx context.Context, r Request) (*payload.Lease, error) {
	charge, err := s.conn.client.core.Reserve(ctx, s.done, uint64(len(r.Data)))
	return charge, s.requestAdmissionError(err)
}

// A fast reply or session failure may have resolved the call before
// submit returns. Transfer the charge only to a still pending call.
func (s *Session) submitCharged(ctx context.Context, request Request, features []byte, tid uint64, charge *payload.Lease) (*RequestCall, error) {
	call, err := s.submit(charge.Context(ctx), request, features, tid, nil)
	if charge != nil {
		s.mu.Lock()
		if call != nil && !call.resolved {
			call.charge = charge
		} else {
			charge.Release()
		}
		s.mu.Unlock()
	}
	return call, err
}

// Only variable-width fields affect admission.
func requestFrameBytes(r Request) uint64 {
	return mdsproto.ClientRequestFrameBytes(cephmds.ClientRequest{
		Path: r.Path, Path2: r.Path2, Releases: r.Releases, GIDs: r.GIDs,
		AlternateName: r.AlternateName, FscryptAuth: r.FscryptAuth, FscryptFile: r.FscryptFile, Data: r.Data,
	})
}

// Position of the mask in the SETATTR arguments and its bits for the fscrypt
// attributes, determined from Ceph v17.2.8 src/include/ceph_fs.h.
const (
	setattrMaskOffset  = 44
	setattrFscryptAuth = 1 << 11
	setattrFscryptFile = 1 << 12
)

// requestUsesFscrypt reports whether an MDS without fscrypt fields would lose a
// part of r. A SETATTR selects the attributes by its mask, and an empty field
// then clears the attribute.
func requestUsesFscrypt(r Request) bool {
	if len(r.FscryptAuth) != 0 || len(r.FscryptFile) != 0 {
		return true
	}
	return r.Op == cephmds.OpSetattr &&
		binary.LittleEndian.Uint32(r.Args[setattrMaskOffset:])&(setattrFscryptAuth|setattrFscryptFile) != 0
}

func (s *Session) checkDirectoryRequest(r Request) error {
	async := r.Flags&cephmds.RequestFlagAsync != 0
	if !async || r.Op == cephmds.OpUnlink {
		if r.Ino != 0 || r.Delegation != nil {
			return errors.New("ceph: only ASYNC CREATE takes a delegated inode")
		}
	} else if r.Op != cephmds.OpCreate || r.Ino == 0 || r.Delegation == nil || r.Delegation.session != s || r.Delegation.op != cephmds.OpCreate {
		return errors.New("ceph: expected ASYNC UNLINK or CREATE with a session grant")
	}
	if !async {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.asyncReadyLocked(); err != nil {
		return err
	}
	if r.Delegation == nil {
		return nil
	}
	if first := r.Delegation.first; first != nil && first.Result == 0 {
		grant, err := first.DecodeCreateExtra()
		if err != nil {
			return err
		}
		for _, interval := range grant.Delegated {
			if r.Ino >= interval.Start && r.Ino-interval.Start < interval.Length {
				return nil
			}
		}
	}
	return errors.New("ceph: inode outside the session grant")
}

func (s *Session) asyncReadyLocked() error {
	if s.state != SessionOpen {
		return ErrSessionNotOpen
	}
	if s.readOnly {
		return errors.New("ceph: read-only MDS session refuses asynchronous mutations")
	}
	if err := requestFeatures(s.open.SupportedFeatures); err != nil {
		return err
	}
	if !FeatureBitsetHas(s.open.SupportedFeatures, ceph.CephFSFeatureDelegIno) {
		return ErrRequestFeatures
	}
	return nil
}

func requestFeatures(features []byte) error {
	for _, bit := range []uint{ceph.CephFSFeatureReplyEncoding, ceph.CephFSFeature32BitsRetryFwd, ceph.CephFSFeatureNewSnaprealmInfo, ceph.CephFSFeatureHasOwnerUIDGID} {
		if !mdsproto.FeatureBitsetHas(features, bit) {
			return ErrRequestFeatures
		}
	}
	return nil
}

func (s *Session) acquireSlot(ctx context.Context) error {
	return s.requestAdmissionError(s.conn.client.core.AcquireCall(ctx, s.done))
}

func (s *Session) requestAdmissionError(err error) error {
	if errors.Is(err, messenger.ErrClosed) {
		if cause := s.Err(); cause != nil {
			return cause
		}
	}
	return err
}

// Client.cc excludes only SETFILELOCK from the completed-request trim
// cursor. Zero means there is no outstanding request that participates.
func oldestRequest(oldest, tid uint64, op uint32) uint64 {
	if op != cephmds.OpSetFileLock && (oldest == 0 || tid < oldest) {
		return tid
	}
	return oldest
}

// submit registers and queues one request with an already allocated TID
// and an acquired MaxInFlight slot, which it releases on failure.
func (s *Session) submit(ctx context.Context, request Request, features []byte, transaction uint64, reconnectOldest *uint64) (*RequestCall, error) {
	m := s.conn
	c := m.client
	release := func() { c.core.ReleaseCall() }
	if request.Op == cephmds.OpFileBlockdiff && c.owner.Snapshot().Monitor.MinimumRelease < 19 {
		release()
		return nil, fmt.Errorf("%w: FILE_BLOCKDIFF requires Squid or later", ceph.ErrRelease)
	}
	// A resend precedes the OPEN of its new session. Submit has checked the
	// request against the MDS of the Lost one.
	if reconnectOldest == nil {
		if err := s.checkFscrypt(requestUsesFscrypt(request)); err != nil {
			release()
			return nil, err
		}
	}
	if uint32(len(request.Releases)) > mdsproto.MaxRequestReleases || uint32(len(request.GIDs)) > mdsproto.MaxRequestGIDs {
		release()
		return nil, fmt.Errorf("ceph: MDS request releases or GIDs: %w", messenger.ErrLimitExceeded)
	}
	call := &RequestCall{session: s, transaction: transaction, op: request.Op, submitted: time.Now()}
	if request.Stamp == (cephmds.Time{}) {
		request.Stamp = cephmds.Time{Seconds: uint32(call.submitted.Unix()), Nanoseconds: uint32(call.submitted.Nanosecond())}
	}
	request.GIDs, request.Releases, request.AlternateName = slices.Clone(request.GIDs), slices.Clone(request.Releases), slices.Clone(request.AlternateName)
	request.FscryptAuth, request.FscryptFile, request.Data = slices.Clone(request.FscryptAuth), slices.Clone(request.FscryptFile), slices.Clone(request.Data)
	call.request = request
	if err := s.lockRequestAdmission(ctx); err != nil {
		release()
		return nil, err
	}
	defer s.unlockRequestAdmission()
	s.mu.Lock()
	if s.state.terminal() {
		err := s.err
		s.mu.Unlock()
		release()
		return nil, err
	}
	if s.state == SessionClosing {
		s.mu.Unlock()
		release()
		return nil, ErrSessionNotOpen
	}
	if reconnectOldest == nil && request.Flags&cephmds.RequestFlagAsync != 0 {
		if err := s.asyncReadyLocked(); err != nil {
			s.mu.Unlock()
			release()
			return nil, err
		}
	}
	if s.requests == nil {
		s.requests = make(map[uint64]*RequestCall)
	}
	if s.requests[transaction] != nil {
		s.mu.Unlock()
		release()
		return nil, errors.New("ceph: MDS request TID already tracked")
	}
	s.requests[transaction] = call
	var oldest uint64
	if reconnectOldest != nil {
		oldest = *reconnectOldest
	} else {
		for tid, pending := range s.requests {
			oldest = oldestRequest(oldest, tid, pending.op)
		}
	}
	s.mu.Unlock()
	wire := cephmds.ClientRequest{OldestClientTID: oldest, MDSMapEpoch: request.MDSMapEpoch, Flags: request.Flags, Retry: request.Retry, Forward: request.Forward,
		Op: request.Op, CallerUID: request.CallerUID, CallerGID: request.CallerGID, Ino: request.Ino, Args: request.Args, OwnerUID: request.OwnerUID, OwnerGID: request.OwnerGID,
		Path: request.Path, Path2: request.Path2, Releases: request.Releases, Stamp: request.Stamp, GIDs: request.GIDs,
		AlternateName: request.AlternateName, FscryptAuth: request.FscryptAuth, FscryptFile: request.FscryptFile, Data: request.Data}
	msg, err := mdsproto.EncodeClientRequest(wire, features)
	if err == nil && uint64(len(msg.Front))+uint64(len(msg.Data))+41 > uint64(c.options.MaxFrameSize) {
		err = fmt.Errorf("ceph: MDS request exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	if err == nil {
		msg.Transaction = transaction
		send := func() error { return m.session.SendControl(ctx, msg) }
		if reconnectOldest != nil {
			err = s.admitOpening(send)
		} else {
			err = send()
		}
	}
	if err != nil {
		s.mu.Lock()
		// Session loss may already have resolved this tracked call while
		// SendControl was waiting for admission. The resolver owns the one
		// slot release; do not release it again or consume another call's slot.
		s.resolveLocked(call, err)
		s.mu.Unlock()
		return nil, err
	}
	return call, nil
}

// ResubmitForwarded refuses rank-bound ASYNC requests. Otherwise it sends
// a forwarded call again on this session, with its
// original TID and stamp and the forward count the MDS reported, as native
// clients resend a forwarded request to the new rank. Retry restarts at zero
// on the destination. This session must name the forward's destination rank
// on another connection of the same control.Client and filesystem label. Original
// embedded releases describe source-rank state and are omitted; the caller
// may send destination capability/lease controls explicitly. Each forwarded
// call can be resubmitted once. The MDS forwards before
// executing, so this is not a replay of executed work.
func (s *Session) ResubmitForwarded(ctx context.Context, call *RequestCall) (*RequestCall, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.conn.client.options.EnableCephFS {
		return nil, ErrCephFSDisabled
	}
	if call == nil || call.session == s || call.session.conn.client != s.conn.client {
		return nil, errors.New("ceph: forwarded call does not belong to another session of this client")
	}
	previous := call.session
	if previous.conn.target.FilesystemID != s.conn.target.FilesystemID {
		return nil, ErrTargetChanged
	}
	previous.mu.Lock()
	var forward *RequestForwardedError
	ok := call.resolved && errors.As(call.err, &forward) && !call.forwarded
	request := call.request
	if ok {
		call.forwarded = true
	}
	previous.mu.Unlock()
	if !ok {
		return nil, errors.New("ceph: only a forwarded call can be resubmitted once")
	}
	undo := func() {
		previous.mu.Lock()
		call.forwarded = false
		previous.mu.Unlock()
	}
	if request.Flags&cephmds.RequestFlagAsync != 0 || forward.DestinationMDS != s.conn.target.Rank {
		undo()
		return nil, ErrTargetChanged
	}
	s.mu.Lock()
	state, terminal, features := s.state, s.err, s.open.SupportedFeatures
	s.mu.Unlock()
	if state.terminal() {
		undo()
		return nil, terminal
	}
	if state != SessionOpen && state != SessionStale {
		undo()
		return nil, ErrSessionNotOpen
	}
	if err := requestFeatures(features); err != nil {
		undo()
		return nil, err
	}
	// Client::handle_client_request_forward resets the per-rank retry
	// counter before rebuilding this logical request for its destination.
	request.Retry = 0
	// Native clients rebuild releases from destination-rank cache state.
	// This transport cannot reuse source cap IDs/sequences or dentry leases.
	request.Releases = nil
	if forward.Forward >= 0 {
		request.Forward = uint32(forward.Forward)
	}
	charge, err := s.reserveRequest(ctx, request)
	if err != nil {
		undo()
		return nil, err
	}
	if err := s.acquireSlot(ctx); err != nil {
		charge.Release()
		undo()
		return nil, err
	}
	resent, err := s.submitCharged(ctx, request, features, call.transaction, charge)
	if err != nil {
		undo()
	}
	return resent, err
}

// resolveLocked completes a call and releases its slot. s.mu is held.
func (s *Session) resolveLocked(call *RequestCall, err error) {
	if call.resolved {
		return
	}
	call.resolved, call.err = true, err
	if call.safe != nil {
		// A safe request is no longer eligible for forwarding or replay.
		// The writer owns its own reference until transmission or ACK.
		call.request = Request{}
	}
	call.charge.Release()
	call.charge = nil
	delete(s.requests, call.transaction)
	s.conn.client.core.ReleaseCall()
}

// failRequestsLocked resolves every pending call when the session ends:
// queued requests may have reached the MDS, so the outcome is unknown.
func (s *Session) failRequestsLocked(cause error) {
	for _, call := range s.requests {
		s.resolveLocked(call, &messenger.OutcomeUnknownError{Cause: cause})
	}
}

// convertedCompletedReply reports the one reply whose operation legitimately
// differs from its request. A retried non-REPLAY MKNOD, MKDIR or SYMLINK whose
// journaled completed-request record holds the inode it created is rewritten
// during clientreplay into LOOKUP (dentry wanted) or GETATTR
// (Server::handle_client_request), and MClientReply copies the rewritten op.
func convertedCompletedReply(request Request, op uint32) bool {
	if request.Retry == 0 || request.Flags&cephmds.RequestFlagReplay != 0 {
		return false
	}
	switch request.Op {
	case cephmds.OpMknod, cephmds.OpMkdir, cephmds.OpSymlink:
	default:
		return false
	}
	if request.Flags&cephmds.RequestFlagWantDentry != 0 {
		return op == cephmds.OpLookup
	}
	return op == cephmds.OpGetattr
}

// dispatchReplyLocked routes MClientReply and MClientRequestForward with s.mu held.
func (s *Session) dispatchReplyLocked(msg message.Message, received time.Time) error {
	call := s.requests[msg.Transaction]
	if call == nil {
		// Calls stay tracked until their safe reply or forward, after which the
		// MDS sends nothing more for that TID on this connection. Any other
		// reply (including one for a raw command TID) is a protocol error.
		return fmt.Errorf("%w: MDS reply for an untracked request", message.ErrFrame)
	}
	if msg.Type == ceph.ClientRequestForwardMessage {
		forward, err := mdsproto.DecodeRequestForward(msg, s.conn.client.options.MaxFrameSize)
		if err != nil {
			return fmt.Errorf("%w: invalid MDS request forward: %w", message.ErrFrame, err)
		}
		if call.first != nil {
			return fmt.Errorf("%w: MDS forwarded a request after replying", message.ErrFrame)
		}
		s.arrival++
		s.resolveLocked(call, &RequestForwardedError{Arrival: s.arrival, Transaction: call.transaction, DestinationMDS: forward.DestinationMDS, Forward: forward.Forward, MustResend: forward.MustResend})
		return nil
	}
	decoded, err := mdsproto.DecodeClientReply(msg, s.conn.client.options.MaxFrameSize)
	if err != nil {
		return fmt.Errorf("%w: invalid MDS reply: %w", message.ErrFrame, err)
	}
	if decoded.Op != call.op && !convertedCompletedReply(call.request, decoded.Op) {
		return fmt.Errorf("%w: MDS reply operation differs from its request", message.ErrFrame)
	}
	s.arrival++
	reply := &Reply{Arrival: s.arrival, Transaction: call.transaction, Op: decoded.Op, Result: decoded.Result, MDSMapEpoch: decoded.MDSMapEpoch, Safe: decoded.Safe,
		IsDentry: decoded.IsDentry, IsTarget: decoded.IsTarget, Trace: decoded.Trace, Extra: decoded.Extra, SnapTrace: decoded.Snap, Received: received}
	switch {
	case call.first == nil:
		call.first = reply
	case !call.first.Safe && reply.Safe:
	default:
		return fmt.Errorf("%w: duplicate MDS reply", message.ErrFrame)
	}
	if reply.Safe {
		call.safe = reply
		s.resolveLocked(call, nil)
	}
	return nil
}
