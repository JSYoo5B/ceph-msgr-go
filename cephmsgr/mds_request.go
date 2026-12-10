package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"slices"
	"time"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// CephFS wire structures shared with the internal codecs. They are raw wire
// values: the library interprets none of them as filesystem state.
type (
	MDSTime           = mdsproto.Time
	MDSFilePath       = mdsproto.FilePath
	MDSRequestRelease = mdsproto.RequestRelease
	MDSReplyCap       = mdsproto.ReplyCap
	MDSFileLayout     = mdsproto.FileLayout
	MDSFragSplit      = mdsproto.FragSplit
	MDSInodeStat      = mdsproto.InodeStat
	MDSDirStat        = mdsproto.DirStat
	MDSLeaseStat      = mdsproto.LeaseStat
	MDSTrace          = mdsproto.Trace
	MDSReaddirEntry   = mdsproto.ReaddirEntry
	MDSReaddir        = mdsproto.Readdir
	MDSSnapRealm      = mdsproto.SnapRealm
	MDSInodeRange     = mdsproto.InodeRange
	MDSCreateExtra    = mdsproto.CreateExtra
	// MDSOptionalMetadata is the decoded option vector of an InodeStat (see
	// MDSInodeStat.DecodeOptionalMetadata): every option raw in wire order and
	// the typed charmap of a directory that has one.
	MDSOptionalMetadata       = mdsproto.OptionalMetadata
	MDSOptionalMetadataOption = mdsproto.OptionalMetadataOption
	MDSCharmap                = mdsproto.Charmap
)

// MDSOptionalMetadataCharmap is the option kind of a directory charmap.
// Reading it needs no CHARMAP client feature: the MDS reports a charmap to
// every REPLY_ENCODING session, and refuses only the creation of an entry in
// such a directory (-EPERM) by a session without that feature, which only
// control.Options.EnableCephFSCharmap declares. Name validation, normalization and
// folding stay with the caller.
const MDSOptionalMetadataCharmap = mdsproto.OptionalMetadataCharmap

// Metadata operation codes and request flags (CEPH_MDS_OP_*, CEPH_MDS_FLAG_*).
const (
	MDSOpLookup       = mdsproto.OpLookup
	MDSOpGetattr      = mdsproto.OpGetattr
	MDSOpLookupHash   = mdsproto.OpLookupHash
	MDSOpLookupParent = mdsproto.OpLookupParent
	MDSOpLookupIno    = mdsproto.OpLookupIno
	MDSOpLookupName   = mdsproto.OpLookupName
	MDSOpSetxattr     = mdsproto.OpSetxattr
	MDSOpRmxattr      = mdsproto.OpRmxattr
	MDSOpSetlayout    = mdsproto.OpSetlayout
	MDSOpSetattr      = mdsproto.OpSetattr
	MDSOpSetFileLock  = mdsproto.OpSetFileLock
	MDSOpGetFileLock  = mdsproto.OpGetFileLock
	MDSOpSetDirLayout = mdsproto.OpSetDirLayout
	MDSOpMknod        = mdsproto.OpMknod
	MDSOpLink         = mdsproto.OpLink
	MDSOpUnlink       = mdsproto.OpUnlink
	MDSOpRename       = mdsproto.OpRename
	MDSOpMkdir        = mdsproto.OpMkdir
	MDSOpRmdir        = mdsproto.OpRmdir
	MDSOpSymlink      = mdsproto.OpSymlink
	MDSOpCreate       = mdsproto.OpCreate
	MDSOpOpen         = mdsproto.OpOpen
	MDSOpReaddir      = mdsproto.OpReaddir
	MDSOpLookupSnap   = mdsproto.OpLookupSnap
	MDSOpMksnap       = mdsproto.OpMksnap
	MDSOpRmsnap       = mdsproto.OpRmsnap
	MDSOpLssnap       = mdsproto.OpLssnap
	MDSOpRenamesnap   = mdsproto.OpRenamesnap

	MDSRequestFlagWantDentry = mdsproto.RequestFlagWantDentry
)

var (
	// ErrCephFSDisabled refuses CephFS metadata operations on a client
	// without control.Options.EnableCephFS.
	ErrCephFSDisabled = errors.New("ceph: CephFS metadata operations require EnableCephFS")
	// ErrMDSRequestFeatures refuses requests when the MDS's OPEN did not
	// advertise the CephFS features this request/reply codec requires.
	ErrMDSRequestFeatures = errors.New("ceph: MDS does not advertise the required CephFS request features")
	// ErrMDSReclaimUnsupported refuses a reclaim when the MDS's OPEN did not
	// advertise RECLAIM_CLIENT.
	ErrMDSReclaimUnsupported = errors.New("ceph: MDS does not advertise RECLAIM_CLIENT")
	// ErrMDSReclaimSelf refuses reclaiming this session's own uuid.
	ErrMDSReclaimSelf = errors.New("ceph: a session cannot reclaim its own uuid")
	// ErrMDSReclaimUncertain refuses a reclaim on a session whose earlier reclaim
	// ended without its reply: the reply has no request identity, so a late one
	// could not be told apart from the answer to a new request. Open a new
	// session instead.
	ErrMDSReclaimUncertain = errors.New("ceph: an earlier MDS reclaim on this session has an unknown outcome")
	// ErrMDSReclaimPending refuses a second concurrent reclaim on a session.
	ErrMDSReclaimPending = errors.New("ceph: an MDS reclaim is already pending on this session")
)

// MDSRequestForwardedError completes a request the MDS forwarded to another
// rank. The library does not resend: the caller chooses whether to submit
// the request to DestinationMDS with Forward attempts recorded.
type MDSRequestForwardedError struct {
	// Arrival orders the forward among the session's replies and pushes.
	Arrival        uint64
	Transaction    uint64
	DestinationMDS int32
	Forward        int32
	MustResend     bool
}

func (e *MDSRequestForwardedError) Error() string {
	return fmt.Sprintf("ceph: MDS forwarded request %d to mds.%d (forward %d)", e.Transaction, e.DestinationMDS, e.Forward)
}

// MDSRequest is one raw MClientRequest. Args is the packed op-specific
// ceph_mds_request_args union, prepared by the caller. Retry and Forward are
// the attempt counters the caller wants to report. Resubmission is always a
// caller decision: ResubmitForwarded and ReconnectSession keep the original
// TID, while a new Submit gets a new one.
// Stamp zero means the local send time. Op is the caller's: GETVXATTR
// (0x00106) and FILE_BLOCKDIFF (0x01405) need no client feature bit, since
// the MDS reads neither op_getvxattr nor blockdiff; a caller that gates them
// as the native client does checks bits 17 and 23 of the OPEN's
// SupportedFeatures and decodes the reply's Extra itself.
type MDSRequest struct {
	Op                   uint32
	Flags                uint32
	MDSMapEpoch          uint32
	Retry, Forward       uint32
	CallerUID, CallerGID uint32
	OwnerUID, OwnerGID   uint32
	GIDs                 []uint64
	Args                 [mdsproto.RequestArgsBytes]byte
	Path, Path2          MDSFilePath
	Releases             []MDSRequestRelease
	AlternateName        []byte
	FscryptAuth          []byte
	FscryptFile          []byte
	Stamp                MDSTime
	// Data is the data segment: a setxattr value or a create's encoded
	// xattr map. It is copied before Submit returns.
	Data []byte
	// ino is the replayed request's target inode (REPLAY only, set by an
	// explicit resubmission after reconnect).
	ino uint64
}

// MDSReply is one MClientReply. Result is the signed wire code (Linux
// numbering); Trace, Extra and SnapTrace are raw blobs, decodable with the
// Decode* methods. Unsafe replies precede safe completion of the same request.
// Safe completion of in-memory operations such as SETFILELOCK does not imply
// journal durability. Op is the MDS's: a retried MKNOD, MKDIR or SYMLINK already in
// the MDS's completed-request record can be answered as LOOKUP or GETATTR.
type MDSReply struct {
	// Arrival orders this reply among the session's replies, pushes and
	// session events in receive order (see MDSSessionEvent.Arrival).
	Arrival                  uint64
	Transaction              uint64
	Op                       uint32
	Result                   int32
	MDSMapEpoch              uint32
	Safe, IsDentry, IsTarget bool
	Trace, Extra, SnapTrace  []byte
	Received                 time.Time
}

func (r MDSReply) DecodeTrace() (MDSTrace, error) {
	return mdsproto.DecodeTrace(r.Trace, r.IsDentry, r.IsTarget)
}

// DecodeReaddir decodes the Extra blob of a successful readdir reply.
func (r MDSReply) DecodeReaddir() (MDSReaddir, error) { return mdsproto.DecodeReaddir(r.Extra) }

// DecodeCreateExtra decodes the Extra blob of a reply to an inode-creating
// request: a CREATE reply, or a completed-request reply answered from the
// MDS's record. The MDS chooses the form per reply: the bare created inode,
// or openc_response_t (Delegation true) when mds_allow_async_dirops is set
// and the session declared DELEG_INO. Delegated ranges are raw server grants
// for asynchronous creates; the library neither allocates from them nor
// submits asynchronous requests, and the MDS drops them when the session
// ends. Other replies carry no created inode and fail to decode.
func (r MDSReply) DecodeCreateExtra() (MDSCreateExtra, error) {
	return mdsproto.DecodeCreateExtra(r.Extra)
}

func (r MDSReply) DecodeSnapTrace() ([]MDSSnapRealm, error) {
	return mdsproto.DecodeSnapTrace(r.SnapTrace)
}

// DecodeMDSSnapTrace decodes a SnapRealmInfoNew snap trace blob, such as
// MDSSnap.Trace or MDSCaps.SnapTrace from a push.
func DecodeMDSSnapTrace(raw []byte) ([]MDSSnapRealm, error) { return mdsproto.DecodeSnapTrace(raw) }

// DecodeMDSOptionalMetadata decodes an InodeStat optional-metadata blob, as
// MDSInodeStat.DecodeOptionalMetadata does.
func DecodeMDSOptionalMetadata(raw []byte) (MDSOptionalMetadata, error) {
	return mdsproto.DecodeOptionalMetadata(raw)
}

// DecodeMDSXattrs decodes an InodeStat xattr blob into name→value.
func DecodeMDSXattrs(raw []byte) (map[string][]byte, error) { return mdsproto.DecodeXattrs(raw) }

// MDSRequestCall tracks one submitted request until its safe reply, a
// forward, or the end of the session. It holds one MaxInFlight slot until
// then; abandoning the local wait does not release it early.
type MDSRequestCall struct {
	session     *MDSSession
	transaction uint64
	op          uint32
	submitted   time.Time
	// request keeps the submitted request (stamp fixed) so the caller can
	// explicitly resubmit it with the same TID after an MDS reconnect.
	request MDSRequest
	// forwarded marks a forwarded call already resubmitted (session.mu).
	forwarded bool
	// guarded by session.mu
	first, safe *MDSReply
	err         error
	resolved    bool
}

// Transaction returns the client transaction ID (TID) assigned at Submit.
func (call *MDSRequestCall) Transaction() uint64 { return call.transaction }

// Wait returns the first reply (unsafe or safe). A forward returns
// *MDSRequestForwardedError; a session that ends first returns its cause
// wrapped in messenger.OutcomeUnknownError. ctx bounds only this local wait.
func (call *MDSRequestCall) Wait(ctx context.Context) (MDSReply, error) {
	return call.wait(ctx, false)
}

// WaitSafe returns the safe reply. If the session ends after an unsafe reply
// the journaled outcome is unknown and an messenger.OutcomeUnknownError is returned.
func (call *MDSRequestCall) WaitSafe(ctx context.Context) (MDSReply, error) {
	return call.wait(ctx, true)
}

func (call *MDSRequestCall) wait(ctx context.Context, safe bool) (MDSReply, error) {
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
			return MDSReply{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return MDSReply{}, ctx.Err()
		}
	}
}

func cloneReply(r MDSReply) MDSReply {
	r.Trace, r.Extra, r.SnapTrace = slices.Clone(r.Trace), slices.Clone(r.Extra), slices.Clone(r.SnapTrace)
	return r
}

// Submit queues one metadata request on an open (or stale) session. ctx
// governs slot admission and write admission only; once Submit returns, the
// request is ordered for transmission. REPLAY and ASYNC flags, a preset
// inode number and an MDS lacking REPLY_ENCODING, 32-bit retry/forward,
// new snaprealm info or owner UID/GID support are refused before sending.
func (s *MDSSession) Submit(ctx context.Context, request MDSRequest) (*MDSRequestCall, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.conn.client.options.EnableCephFS {
		return nil, ErrCephFSDisabled
	}
	if request.Flags&^mdsproto.RequestFlagWantDentry != 0 {
		return nil, errors.New("ceph: MDS request flags other than WANT_DENTRY are unsupported")
	}
	s.mu.Lock()
	state, terminal, features := s.state, s.err, s.open.SupportedFeatures
	s.mu.Unlock()
	if state.terminal() {
		return nil, terminal
	}
	if state != MDSSessionOpen && state != MDSSessionStale {
		return nil, errors.New("ceph: MDS session is not open")
	}
	if err := requestFeatures(features); err != nil {
		return nil, err
	}
	if err := s.acquireSlot(ctx); err != nil {
		return nil, err
	}
	transaction, err := s.conn.client.nextMDSTransaction()
	if err != nil {
		<-s.conn.client.core.Calls
		return nil, err
	}
	return s.submit(ctx, request, features, transaction)
}

func requestFeatures(features []byte) error {
	for _, bit := range []uint{ceph.CephFSFeatureReplyEncoding, ceph.CephFSFeature32BitsRetryFwd, ceph.CephFSFeatureNewSnaprealmInfo, ceph.CephFSFeatureHasOwnerUIDGID} {
		if !mdsproto.FeatureBitsetHas(features, bit) {
			return ErrMDSRequestFeatures
		}
	}
	return nil
}

func (s *MDSSession) acquireSlot(ctx context.Context) error {
	select {
	case s.conn.client.core.Calls <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return s.Err()
	}
}

// submit registers and queues one request with an already allocated TID
// and an acquired MaxInFlight slot, which it releases on failure.
func (s *MDSSession) submit(ctx context.Context, request MDSRequest, features []byte, transaction uint64) (*MDSRequestCall, error) {
	m := s.conn
	c := m.client
	release := func() { <-c.core.Calls }
	if uint32(len(request.Releases)) > mdsproto.MaxRequestReleases || uint32(len(request.GIDs)) > mdsproto.MaxRequestGIDs {
		release()
		return nil, fmt.Errorf("ceph: MDS request releases or GIDs: %w", messenger.ErrLimitExceeded)
	}
	call := &MDSRequestCall{session: s, transaction: transaction, op: request.Op, submitted: time.Now()}
	if request.Stamp == (MDSTime{}) {
		request.Stamp = MDSTime{Seconds: uint32(call.submitted.Unix()), Nanoseconds: uint32(call.submitted.Nanosecond())}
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
	if s.state == MDSSessionClosing {
		s.mu.Unlock()
		release()
		return nil, errors.New("ceph: MDS session is closing")
	}
	if s.requests == nil {
		s.requests = make(map[uint64]*MDSRequestCall)
	}
	if s.requests[transaction] != nil {
		s.mu.Unlock()
		release()
		return nil, errors.New("ceph: MDS request TID already tracked")
	}
	s.requests[transaction] = call
	// SETFILELOCK changes only the MDS's in-memory lock state and is not
	// recorded among journaled completed requests. Native Client::make_request
	// and unregister_request exclude it from the completed-request trim cursor.
	var oldest uint64
	for tid, pending := range s.requests {
		if pending.op != mdsproto.OpSetFileLock && (oldest == 0 || tid < oldest) {
			oldest = tid
		}
	}
	s.mu.Unlock()
	wire := mdsproto.ClientRequest{OldestClientTID: oldest, MDSMapEpoch: request.MDSMapEpoch, Flags: request.Flags, Retry: request.Retry, Forward: request.Forward,
		Op: request.Op, CallerUID: request.CallerUID, CallerGID: request.CallerGID, Ino: request.ino, Args: request.Args, OwnerUID: request.OwnerUID, OwnerGID: request.OwnerGID,
		Path: request.Path, Path2: request.Path2, Releases: request.Releases, Stamp: request.Stamp, GIDs: request.GIDs,
		AlternateName: request.AlternateName, FscryptAuth: request.FscryptAuth, FscryptFile: request.FscryptFile, Data: request.Data}
	msg, err := mdsproto.EncodeClientRequest(wire, features)
	if err == nil && uint64(len(msg.Front))+uint64(len(msg.Data))+41 > uint64(c.options.MaxFrameSize) {
		err = fmt.Errorf("ceph: MDS request exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	if err == nil {
		msg.Transaction = transaction
		err = m.session.SendControl(ctx, msg)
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

// ResubmitForwarded sends a forwarded call again on this session, with its
// original TID and stamp and the forward count the MDS reported, as native
// clients resend a forwarded request to the new rank. Retry restarts at zero
// on the destination. This session must name the forward's destination rank
// on another connection of the same control.Client and filesystem label. Original
// embedded releases describe source-rank state and are omitted; the caller
// may send destination capability/lease controls explicitly. Each forwarded
// call can be resubmitted once. The MDS forwards before
// executing, so this is not a replay of executed work.
func (s *MDSSession) ResubmitForwarded(ctx context.Context, call *MDSRequestCall) (*MDSRequestCall, error) {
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
		return nil, ErrMDSTargetChanged
	}
	previous.mu.Lock()
	var forward *MDSRequestForwardedError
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
	if forward.DestinationMDS != s.conn.target.Rank {
		undo()
		return nil, ErrMDSTargetChanged
	}
	s.mu.Lock()
	state, terminal, features := s.state, s.err, s.open.SupportedFeatures
	s.mu.Unlock()
	if state.terminal() {
		undo()
		return nil, terminal
	}
	if state != MDSSessionOpen && state != MDSSessionStale {
		undo()
		return nil, errors.New("ceph: MDS session is not open")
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
	if err := s.acquireSlot(ctx); err != nil {
		undo()
		return nil, err
	}
	resent, err := s.submit(ctx, request, features, call.transaction)
	if err != nil {
		undo()
	}
	return resent, err
}

// resolveLocked completes a call and releases its slot. s.mu is held.
func (s *MDSSession) resolveLocked(call *MDSRequestCall, err error) {
	if call.resolved {
		return
	}
	call.resolved, call.err = true, err
	delete(s.requests, call.transaction)
	<-s.conn.client.core.Calls
}

// failRequestsLocked resolves every pending call when the session ends:
// queued requests may have reached the MDS, so the outcome is unknown.
func (s *MDSSession) failRequestsLocked(cause error) {
	for _, call := range s.requests {
		s.resolveLocked(call, &messenger.OutcomeUnknownError{Cause: cause})
	}
}

// dispatchReply routes MClientReply and MClientRequestForward. s.mu is held.
// convertedCompletedReply reports the one reply whose operation legitimately
// differs from its request. A retried non-REPLAY MKNOD, MKDIR or SYMLINK whose
// journaled completed-request record holds the inode it created is rewritten
// during clientreplay into LOOKUP (dentry wanted) or GETATTR
// (Server::handle_client_request), and MClientReply copies the rewritten op.
func convertedCompletedReply(request MDSRequest, op uint32) bool {
	if request.Retry == 0 || request.Flags&mdsproto.RequestFlagReplay != 0 {
		return false
	}
	switch request.Op {
	case mdsproto.OpMknod, mdsproto.OpMkdir, mdsproto.OpSymlink:
	default:
		return false
	}
	if request.Flags&mdsproto.RequestFlagWantDentry != 0 {
		return op == mdsproto.OpLookup
	}
	return op == mdsproto.OpGetattr
}

func (s *MDSSession) dispatchReplyLocked(msg message.Message, received time.Time) error {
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
		s.resolveLocked(call, &MDSRequestForwardedError{Arrival: s.arrival, Transaction: call.transaction, DestinationMDS: forward.DestinationMDS, Forward: forward.Forward, MustResend: forward.MustResend})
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
	reply := &MDSReply{Arrival: s.arrival, Transaction: call.transaction, Op: decoded.Op, Result: decoded.Result, MDSMapEpoch: decoded.MDSMapEpoch, Safe: decoded.Safe,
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
