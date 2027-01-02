package mds

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrSessionReconnectDenied reports an MDS CLOSE answering a reconnect:
// the MDS was not in its reconnect phase, refused sessions, or no longer held
// the session. The returned error joins this sentinel with ErrSessionClosed.
var ErrSessionReconnectDenied = errors.New("ceph: MDS denied the CephFS session reconnect")

// ReconnectCapFlush is one pending dirty cap message the caller explicitly
// chooses to send before MClientReconnect. Native early_kick_flushing_caps
// uses UPDATE and FLUSHSNAP with their original flush TIDs. The caller owns
// the immutable metadata, cap/snapshot ordering and prior data writeback;
// this value does not cause an OSD write or an automatic retry.
type ReconnectCapFlush struct {
	Caps     cephmds.Caps
	FlushTID uint64
}

// ReconnectState is what the MDS needs to restore a client's capabilities
// after it restarts: one entry per held head-inode capability (with its short
// path, wanted/issued masks, realm and opaque file-lock blob) and the snap
// realms they belong to. The caller owns these values; native clients reset
// cap sequence numbers before reconnecting. Caps are sent ordered by inode as
// cap_reconnect_t v2 and realms as snaprealm_reconnect_t v1, with every realm
// in the final message. The whole exchange is limited to 1<<20 caps and 1<<16
// realms, and a duplicate cap inode, a cap that cannot fit one message or
// realms that cannot fit the final message are refused before any admission.
// The complete message sequence is materialized first, so MaxMessageSize
// bounds each message, not the caller's total state. Once a fragment enters
// the writer the MDS may have received a prefix; nothing is rolled back or
// retried.
type ReconnectState struct {
	// MaxMessageSize optionally bounds each MClientReconnect, including its
	// message header, independently of bootstrap/receive MaxFrameSize. Zero
	// uses MaxFrameSize; a nonzero value must be between 1 KiB and that
	// limit. It does not change the bounds of Resubmit or PendingCapFlushes.
	// The complete state is validated before any reconnect work is admitted.
	MaxMessageSize uint32
	Caps           []cephmds.CapReconnect
	Realms         []cephmds.RealmReconnect
	// PendingCapFlushes is sent in caller order after Resubmit and before
	// the first MClientReconnect. Entries must be dirty UPDATE or FLUSHSNAP,
	// name a nonzero inode, have distinct nonzero original flush TIDs, and
	// zero Seq, IssueSeq and MigrateSeq for the new incarnation. OldestFlushTID must be nonzero and
	// no greater than FlushTID; it may name another outstanding flush not in
	// this list. SnapFollows, flags and metadata are preserved, not derived.
	// Each encoded message and the whole list including message headers must
	// fit MaxFrameSize. The entire list is validated and copied before any
	// request or flush is admitted. No entry is selected automatically.
	// Fscrypt fields in a flush or resubmitted request require SERVER_REEF
	// on the replacement connection. Otherwise ReconnectSession returns
	// ceph.ErrRelease before admitting any part of the batch.
	PendingCapFlushes []ReconnectCapFlush
	// Resubmit lists calls of the Lost session that the caller explicitly
	// chooses to send again with their original TIDs, before the reconnect
	// message. Each resend needs one MaxInFlight slot. The batch waits under
	// ctx for capacity before submitting any resend. A batch larger than
	// MaxInFlight returns messenger.ErrLimitExceeded.
	// Caller order is preserved. Every resend carries the smallest
	// selected TID excluding SETFILELOCK, or zero for locks alone.
	// A call that received an unsafe reply
	// is sent with the REPLAY flag and the target inode from that reply; a
	// call without any reply is sent with its retry count increased. Cap
	// releases are dropped (they predate the capability reconnect). The MDS
	// answers from its completed-request record when it already journaled
	// the TID, so this is not a blind re-execution, but a request it never
	// received does execute. Safe-replied and forwarded calls are refused.
	Resubmit []*RequestCall
}

// ReconnectSession reattaches the CephFS session of a Lost previous session
// to a new incarnation of the same MDS rank during that MDS's reconnect phase
// (pinned Server::handle_client_reconnect). m must be a new connection, opened
// by the caller to the new daemon address with the same filesystem label and
// rank, by the same control.Client identity; close the previous connection first (its
// failed handle keeps the filesystem/rank cache slot). The caller learns the
// new address and ceph/mds.StateReconnect from its MDSMap watch. A reconnect sent
// to an MDS that already left its reconnect phase is denied. The state is sent as MClientReconnect v5
// (split into several messages with the "more" flag when it exceeds a frame);
// the MDS answers OPEN, which starts a new local session generation with push
// sequence zero, or CLOSE (ErrSessionReconnectDenied). Reconnect ignores
// options.Metadata because MClientReconnect carries no client metadata.
// The original EnableMetrics choice is retained. A new OPEN without metric
// flags disables sending until the MDS advertises the types again.
// Reclaim still checks the uuid from the original OPEN. REJECT returns
// *SessionRejectedError. Only the caller's Resubmit and PendingCapFlushes
// choices are admitted; nothing is selected automatically. ctx follows
// OpenSession: after the first message is queued its expiry returns the
// still-opening session with a messenger.OutcomeUnknownError. When selected cap
// flushes entered the writer, a reconnect failure (including CLOSE/REJECT)
// also preserves their unknown outcome and wraps the original typed cause.
func (m *Connection) ReconnectSession(ctx context.Context, previous *Session, state ReconnectState, options SessionOptions) (*Session, []*RequestCall, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	c := m.client
	if !c.options.EnableCephFS {
		return nil, nil, ErrCephFSDisabled
	}
	if err := validateSessionOptions(&options); err != nil {
		return nil, nil, err
	}
	if previous == nil || previous.conn.client != c || previous.conn == m {
		return nil, nil, errors.New("ceph: MDS reconnect requires a previous session of this client on another connection")
	}
	status := previous.Status()
	if status.State != SessionLost {
		return nil, nil, errors.New("ceph: MDS reconnect requires a Lost previous session")
	}
	if status.GlobalID != m.globalID {
		return nil, nil, ErrIdentityChanged
	}
	if status.Target.FilesystemID != m.target.FilesystemID || status.Target.Rank != m.target.Rank {
		return nil, nil, ErrTargetChanged
	}
	if previous.conn.address == m.address {
		return nil, nil, ErrSessionActive
	}
	features := status.Open.SupportedFeatures
	if !mdsproto.FeatureBitsetHas(features, ceph.CephFSFeatureMultiReconnect) {
		return nil, nil, ErrRequestFeatures
	}
	resends, err := resubmissions(previous, state.Resubmit)
	if err != nil {
		return nil, nil, err
	}
	if len(resends) != 0 {
		if err := requestFeatures(features); err != nil {
			return nil, nil, err
		}
	}
	// All resends precede OPEN. Check the whole batch against SERVER_IDENT
	// before an earlier, valid call can enter the writer.
	for _, r := range resends {
		if err := m.checkFscrypt(requestUsesFscrypt(r.request)); err != nil {
			return nil, nil, err
		}
	}
	messages, err := reconnectMessages(state, c.options.MaxFrameSize)
	if err != nil {
		return nil, nil, err
	}
	for _, flush := range state.PendingCapFlushes {
		if err := m.checkFscrypt(capsUseFscrypt(flush.Caps)); err != nil {
			return nil, nil, err
		}
	}
	previous.mu.Lock()
	extended := previous.extendedCaps
	previous.mu.Unlock()
	flushes, err := reconnectCapFlushMessages(state.PendingCapFlushes, c.options.MaxFrameSize, extended)
	if err != nil {
		return nil, nil, err
	}
	// beginSession's prepare callback sends Resubmit first. Keeping the
	// explicitly chosen flushes in its opening sequence uses the same
	// ordered admission and uncertain-outcome rules as reconnect itself.
	messages = append(flushes, messages...)
	options.EnableMetrics = previous.metrics
	return m.startReconnect(ctx, options, previous.uuid, status.Generation, reconnectPlan{
		features: features, extended: extended, resends: resends, messages: messages, hasFlushes: len(flushes) != 0,
	})
}

type reconnectPlan struct {
	features             []byte
	extended, hasFlushes bool
	resends              []resubmission
	messages             []message.Message
}

func (m *Connection) startReconnect(ctx context.Context, options SessionOptions, uuid string, generation uint64, plan reconnectPlan) (*Session, []*RequestCall, error) {
	c, resends := m.client, plan.resends
	// Every resubmitted call holds a MaxInFlight slot like a new request.
	if err := c.core.AcquireCalls(ctx, len(resends)); err != nil {
		return nil, nil, err
	}
	// Each submit takes ownership of one reservation even when it fails.
	// Keep the unsubmitted suffix here, including a refusal before prepare.
	remaining := len(resends)
	defer func() {
		for range remaining {
			c.core.ReleaseCall()
		}
	}()
	// Protect completed records even for calls that have not yet been
	// registered, regardless of resend order or early replies.
	var oldest uint64
	for _, r := range resends {
		oldest = oldestRequest(oldest, r.transaction, r.request.Op)
	}
	var calls []*RequestCall
	var opening *Session
	prepare := func(session *Session) error {
		opening = session
		// The new incarnation may not push a grant before the first update.
		session.mu.Lock()
		session.extendedCaps = plan.extended
		session.mu.Unlock()
		for _, r := range resends {
			remaining--
			call, err := session.submit(ctx, r.request, plan.features, submission{transaction: r.transaction, reconnect: true, oldest: oldest})
			if err != nil {
				return err
			}
			calls = append(calls, call)
		}
		return nil
	}
	session, err := m.beginSession(ctx, options, plan.messages, uuid, generation, prepare)
	if err != nil {
		var unknown *messenger.OutcomeUnknownError
		// A failure while waiting for OPEN can otherwise return its raw
		// cause even though a chosen dirty flush entered the writer. Even
		// CLOSE/REJECT describes the reconnect refusal, not rollback of an
		// earlier cap flush. Preserve the typed cause and its uncertainty.
		if plan.hasFlushes && opening != nil && !errors.As(err, &unknown) {
			opening.mu.Lock()
			queued := opening.queued
			opening.mu.Unlock()
			if queued {
				err = &messenger.OutcomeUnknownError{Cause: err}
			}
		}
		if session != nil && errors.As(err, &unknown) {
			return session, calls, err
		}
		return nil, nil, err
	}
	return session, calls, nil
}

func reconnectCapFlushMessages(chosen []ReconnectCapFlush, limit uint32, extended bool) ([]message.Message, error) {
	if len(chosen) == 0 {
		return nil, nil
	}
	// The minimum encoded frame also bounds the number of entries before
	// allocating the duplicate-TID table or any message-owned buffers.
	if uint64(len(chosen)) > uint64(limit)/mdsproto.CapsFrameBytes(cephmds.Caps{}) {
		return nil, fmt.Errorf("ceph: MDS reconnect cap flush list exceeds frame budget: %w", messenger.ErrLimitExceeded)
	}
	if extended {
		chosen = slices.Clone(chosen)
		for i := range chosen {
			if chosen[i].Caps.SubvolumeID == nil {
				chosen[i].Caps.SubvolumeID = new(uint64)
			}
		}
	}
	seen := make(map[uint64]bool, len(chosen))
	var total uint64
	for _, flush := range chosen {
		caps := flush.Caps
		if caps.Op != cephmds.CapOpUpdate && caps.Op != cephmds.CapOpFlushSnap {
			return nil, errors.New("ceph: MDS reconnect cap flush must be UPDATE or FLUSHSNAP")
		}
		if caps.Ino == 0 || caps.Dirty == 0 || flush.FlushTID == 0 || seen[flush.FlushTID] ||
			caps.OldestFlushTID == 0 || caps.OldestFlushTID > flush.FlushTID ||
			caps.Seq != 0 || caps.IssueSeq != 0 || caps.MigrateSeq != 0 {
			return nil, errors.New("ceph: MDS reconnect cap flush needs dirty inode metadata, distinct original TID, valid oldest TID and reset cap sequences")
		}
		seen[flush.FlushTID] = true
		total += mdsproto.CapsFrameBytes(caps)
		if total > uint64(limit) {
			return nil, fmt.Errorf("ceph: MDS reconnect cap flush list exceeds frame budget: %w", messenger.ErrLimitExceeded)
		}
	}
	// Encode only after every entry and the aggregate budget passed. Front
	// fields and xattrs are copied by encodeMDSCaps/EncodeCaps.
	out := make([]message.Message, 0, len(chosen))
	for _, flush := range chosen {
		msg, err := encodeMDSCaps(flush.Caps, flush.FlushTID, limit)
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, nil
}

type resubmission struct {
	request     Request
	transaction uint64
}

// resubmissions validates the caller's choice and derives each resend.
func resubmissions(previous *Session, chosen []*RequestCall) ([]resubmission, error) {
	var out []resubmission
	seen := make(map[uint64]bool, len(chosen))
	for _, call := range chosen {
		if call == nil || call.session != previous {
			return nil, errors.New("ceph: resubmitted call does not belong to the Lost session")
		}
		previous.mu.Lock()
		first, safe, resolved, cause := call.first, call.safe, call.resolved, call.err
		request := call.request
		previous.mu.Unlock()
		var unknown *messenger.OutcomeUnknownError
		if !resolved || safe != nil || !errors.As(cause, &unknown) || seen[call.transaction] {
			return nil, errors.New("ceph: only distinct calls with an unknown outcome can be resubmitted")
		}
		seen[call.transaction] = true
		if request.Retry == ^uint32(0) {
			return nil, errors.New("ceph: MDS request retry count exhausted")
		}
		request.Retry++
		request.Releases = nil
		if first != nil && !first.Safe {
			request.Flags |= cephmds.RequestFlagReplay
			if first.IsTarget && request.Flags&cephmds.RequestFlagAsync == 0 {
				if trace, err := mdsproto.DecodeTrace(first.Trace, mdsproto.TraceShape{Dentry: first.IsDentry, Target: true}); err == nil && trace.Target != nil {
					request.Ino = trace.Target.Ino
				}
			}
		}
		out = append(out, resubmission{request: request, transaction: call.transaction})
	}
	return out, nil
}

// reconnectMessages splits the state into MClientReconnect messages within
// the selected logical message budget: caps in inode order, all realms in the last message, "more" set
// on every message but the last. Sizes follow the v5 data layout.
func reconnectMessages(state ReconnectState, limit uint32) ([]message.Message, error) {
	// These are exchange-wide collection bounds, not per-fragment allowances.
	// Refuse before cloning, sorting or materializing any encoded message.
	if len(state.Caps) > mdsproto.MaxReconnectCaps || len(state.Realms) > mdsproto.MaxReconnectRealms {
		return nil, fmt.Errorf("ceph: MDS reconnect state exceeds collection limits: %w", messenger.ErrLimitExceeded)
	}
	if state.MaxMessageSize != 0 {
		if state.MaxMessageSize < 1024 || state.MaxMessageSize > limit {
			return nil, fmt.Errorf("ceph: MDS reconnect message limit must be between 1 KiB and MaxFrameSize: %w", messenger.ErrLimitExceeded)
		}
		limit = state.MaxMessageSize
	}
	const envelope = 4 + 4 + 1 + message.HeaderSize // cap count, realm count, more flag, message header
	capSize := func(c cephmds.CapReconnect) uint64 {
		return 8 + 6 + 4 + uint64(len(c.Path)) + 36 + uint64(len(c.Flock)) + 8
	}
	realms := uint64(len(state.Realms)) * (6 + 24)
	if envelope+realms > uint64(limit) {
		return nil, fmt.Errorf("ceph: MDS reconnect realms exceed the message limit: %w", messenger.ErrLimitExceeded)
	}
	for _, c := range state.Caps {
		if envelope+capSize(c) > uint64(limit) {
			return nil, fmt.Errorf("ceph: MDS reconnect capability exceeds the message limit: %w", messenger.ErrLimitExceeded)
		}
	}
	caps := slices.Clone(state.Caps)
	slices.SortFunc(caps, func(a, b cephmds.CapReconnect) int { return cmp.Compare(a.Ino, b.Ino) })
	// Native caps are one map keyed by inode across the entire exchange.
	// Per-message codec checks cannot catch duplicates split across chunks.
	for i := 1; i < len(caps); i++ {
		if caps[i-1].Ino == caps[i].Ino {
			return nil, fmt.Errorf("ceph: duplicate MDS reconnect inode: %w", errors.Join(messenger.ErrLimitExceeded, mdsproto.ErrRequest))
		}
	}
	var messages []message.Message
	emit := func(chunk []cephmds.CapReconnect, realms []cephmds.RealmReconnect, more bool) error {
		msg, err := mdsproto.EncodeOrderedReconnect(chunk, realms, more)
		if err != nil {
			return fmt.Errorf("ceph: MDS reconnect state: %w", errors.Join(messenger.ErrLimitExceeded, err))
		}
		messages = append(messages, msg)
		return nil
	}
	start, used := 0, uint64(envelope)
	for i, c := range caps {
		size := capSize(c)
		if used+size > uint64(limit) {
			if err := emit(caps[start:i], nil, true); err != nil {
				return nil, err
			}
			start, used = i, envelope
		}
		used += size
	}
	if used+realms > uint64(limit) {
		if err := emit(caps[start:], nil, true); err != nil {
			return nil, err
		}
		start = len(caps)
	}
	if err := emit(caps[start:], state.Realms, false); err != nil {
		return nil, err
	}
	return messages, nil
}
