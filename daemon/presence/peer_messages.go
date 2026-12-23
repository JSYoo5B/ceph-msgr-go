package presence

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// MGR daemon messages on a Peer (protocol stage 3).
//
// Inbound, a peer's MMgrOpen, MMgrUpdate, MMgrReport, MPGStats, MMgrClose,
// MMgrCommand and MCommand are decoded in arrival order by internal/proto/mgr
// and internal/proto/command and delivered beside their raw
// segments; a malformed one ends the session. A report's packed counters
// are read against the declarations of the same connection
// (mgr.MgrCounterSchema): a new session, also of the same stock daemon
// after it reconnects, starts with no declarations, as the stock sender
// does. Those declarations are retained for the connection's life within
// mgr.MaxMgrCounterSchemaTypes paths and mgr.MaxMgrCounterSchemaPathBytes
// path bytes; a report that would pass either ends the session with an
// error wrapping messenger.ErrLimitExceeded, its declarations uncommitted (native
// keeps them without a bound). Nothing is interpreted beyond the wire: a
// non-service OSD's open, the metric payloads, the PG statistics, a close
// and a command mean what the consumer decides.
//
// The consumer can send Configure and, on an OSD session, Scrub and
// ForceRecovery. Replies include the acknowledgement of a received close
// (PeerClose.Acknowledge, native handle_close's echo) and the reply to a
// received command (PeerCommand.Reply, in the family it came in, with its
// TID). A close or command carries a reply handle bound to the connection
// that received it and to the message family and TID it carried, captured
// at receipt. Editing the exported fields does not change the handle.
//
// A handle answers at most once. Under the peer lock, an answer through a
// spent or busy handle fails with ErrReplyDuplicate. An open handle whose
// connection has ended fails with ErrReplyExpired. Both refusals wrap
// messenger.ErrNotSent for this attempt. Neither reopens the handle.
// If ctx ends before the original attempt starts writing, the caller can
// retry on the same live connection after that attempt returns the context
// error wrapped with messenger.ErrNotSent.
//
// A nil error means the frame was written to the socket. It does not
// confirm processing by the peer. A messenger.OutcomeUnknownError means
// the write started and its outcome is uncertain. Both spend the handle.
// A stock client can resend its pending commands with the same TID on a
// new connection. Each arrives as a new command with its own handle.

// ErrReplyExpired identifies an answer refused because its connection
// ended. The returned error also wraps messenger.ErrNotSent.
var ErrReplyExpired = errors.New("ceph: reply handle expired with its connection")

// ErrReplyDuplicate identifies an answer refused because an earlier
// answer is in progress or the handle is spent. The returned error also
// wraps messenger.ErrNotSent for the duplicate attempt only. The refusal
// never reopens the handle. Only the original attempt's outcome determines
// whether the caller can retry.
var ErrReplyDuplicate = errors.New("ceph: command or close reply already sent or in progress")

// Command families a MGR receives: MMgrCommand (a client command or MON proxy)
// and MCommand (a tell to this MGR). A reply goes back in the same family.
const (
	// MgrCommandFamily selects the MgrCommand wire format.
	MgrCommandFamily = ceph.MgrCommandMessage
	// TellCommandFamily selects the TellCommand wire format.
	TellCommandFamily = ceph.TellCommandMessage
)

// PeerReport is a received MMgrReport with its packed counters read
// against the connection's declarations, in packed (ascending path) order.
type PeerReport struct {
	cephmgr.MgrDaemonReport
	Counters []cephmgr.MgrCounterValue
}

// PeerClose is a received MMgrClose. Acknowledge sends native's echo.
type PeerClose struct {
	DaemonName, ServiceName string
	Generation              uint64
	close                   mgr.MgrDaemonClose
	handle                  *peerReply
}

// PeerCommand is a received MMgrCommand or MCommand: its family, TID,
// FSID field, command strings and bulk input (the data segment), on the
// connection Generation. Executing it is the consumer's. The exported
// fields are a report of what arrived: Reply answers with the family and
// TID its handle captured on receipt, so editing them, on this value or on
// a copy sharing its handle, never changes the correlation.
type PeerCommand struct {
	Family      uint16
	Transaction uint64
	FSID        ceph.FSID
	Command     []string
	Input       []byte
	Generation  uint64
	handle      *peerReply
}

// peerReply is one reply handle: its connection and, for a command, the
// family and TID received, fixed at receipt. state is guarded by its
// peer's mu.
type peerReply struct {
	peer        *Peer
	family      uint16
	transaction uint64
	state       uint8
}

// answer sends one reply through h, once.
func (h *peerReply) answer(ctx context.Context, m message.Message) error {
	p := h.peer
	done := ctx.Done()
	p.mu.Lock()
	switch {
	case h.state != daemon.ReplyOpen:
		p.mu.Unlock()
		return daemon.NotSent(ErrReplyDuplicate)
	case p.err != nil:
		cause := p.err
		h.state = daemon.ReplyDone
		p.mu.Unlock()
		return fmt.Errorf("%w: %w", ErrReplyExpired, daemon.NotSent(cause))
	case daemon.Signaled(done):
		p.mu.Unlock()
		return daemon.NotSent(ctx.Err())
	}
	h.state = daemon.ReplySending
	p.mu.Unlock()
	err := p.session.Deliver(ctx, m)
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case err == nil:
		h.state = daemon.ReplyDone
		return nil
	case errors.Is(err, messenger.ErrNotSent):
		if p.err != nil || p.session.Err() != nil {
			h.state = daemon.ReplyDone
			return fmt.Errorf("%w: %w", ErrReplyExpired, err)
		}
		h.state = daemon.ReplyOpen
		return err
	default:
		h.state = daemon.ReplyDone
		return err
	}
}

// Acknowledge sends native handle_close's acknowledgement: the received
// MMgrClose, byte for byte, back on its connection. A stock MgrClient
// waits for it (up to mgr_client_service_daemon_unregister_timeout) before
// it shuts down. Removing the daemon from any state is the consumer's.
// A missing handle or invalid echo wraps messenger.ErrNotSent.
// A duplicate acknowledgement wraps ErrReplyDuplicate and messenger.ErrNotSent.
// It does not reopen the handle or change the first acknowledgement's outcome.
func (c *PeerClose) Acknowledge(ctx context.Context) error {
	if c == nil || c.handle == nil {
		return daemon.NotSent(errors.New("ceph: no received MGR close to acknowledge"))
	}
	m, err := mgr.MgrCloseEcho(c.close)
	if err != nil {
		return daemon.NotSent(err)
	}
	return c.handle.answer(ctx, m)
}

// Reply answers the command in its family (MMgrCommandReply or
// MCommandReply) with its TID: the signed result, the status string and
// the bulk output as the data segment. The family and TID are the
// received ones, captured by the handle. A missing handle wraps
// messenger.ErrNotSent. The Family and Transaction fields
// are not read. A reply whose whole message (the 41-byte message header
// included) exceeds MaxFrameSize is refused with an error wrapping
// messenger.ErrNotSent and messenger.ErrLimitExceeded without changing
// the handle. A duplicate wraps ErrReplyDuplicate and messenger.ErrNotSent
// and does not reopen the handle. If the original attempt returns a context
// error with messenger.ErrNotSent before writing, the caller may retry on
// the same live connection. A completed or uncertain write is final.
func (c *PeerCommand) Reply(ctx context.Context, result int32, status string, output []byte) error {
	if c == nil || c.handle == nil {
		return daemon.NotSent(errors.New("ceph: no received command to reply to"))
	}
	h := c.handle
	m, err := command.CommandReplyFor(h.family, h.transaction, ceph.Result{Code: result, Message: status, Data: output}, h.peer.options.MaxFrameSize)
	if err != nil {
		return daemon.NotSent(err)
	}
	return c.handle.answer(ctx, m)
}
