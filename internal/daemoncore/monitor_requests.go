package daemoncore

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

const maxCommandWords = 1024
const maxLogEntries = 65536

// SendLog sends caller-ordered entries with the admitted cluster FSID.
func (s *MonitorSession[T]) SendLog(ctx context.Context, entries []cephmon.LogEntry, refuse func(error) error) error {
	if len(entries) == 0 || len(entries) > maxLogEntries {
		return s.request(ctx, message.Message{}, fmt.Errorf("%w: a log batch needs 1 to %d entries", ceph.ErrDaemonClientContent, maxLogEntries), refuse)
	}
	m, err := mon.EncodeMonLog(cephmon.LogBatch{FSID: s.fsid(), Entries: entries}, s.Limit())
	return s.request(ctx, m, err, refuse)
}

// request checks an encoded request against the frame limit, marks a refusal
// as the role's and sends it.
func (s *MonitorSession[T]) request(ctx context.Context, m message.Message, err error, refuse func(error) error) error {
	if err == nil && m.FrameSize() > uint64(s.Limit()) {
		err = fmt.Errorf("%w: %w", ceph.ErrDaemonClientContent, wire.ErrLimit)
	}
	if err != nil {
		if refuse != nil {
			err = refuse(err)
		}
		return daemon.NotSent(err)
	}
	return s.Send(ctx, m, nil)
}

// SendCommand sends MMonCommand 1/1 with header TID transaction and the
// daemon's FSID.
func (s *MonitorSession[T]) SendCommand(ctx context.Context, transaction uint64, cmd []string, input []byte, refuse func(error) error) error {
	var m message.Message
	var err error
	if len(cmd) == 0 || len(cmd) > maxCommandWords {
		err = fmt.Errorf("%w: a MON command needs 1 to %d strings", ceph.ErrDaemonClientContent, maxCommandWords)
	} else {
		// Bound the raw bytes before allocating the encoded front. The
		// final check also accounts for the envelope and field lengths.
		size := uint64(len(input))
		for _, word := range cmd {
			size += uint64(len(word))
			if size > uint64(s.Limit()) {
				return s.request(ctx, m, fmt.Errorf("%w: %w", ceph.ErrDaemonClientContent, wire.ErrLimit), refuse)
			}
		}
		m = command.MonCommand(s.fsid(), cmd, input)
		m.Transaction = transaction
	}
	return s.request(ctx, m, err, refuse)
}

// QueryMapVersion sends MMonGetVersion 1/1 for what with transaction as both
// header TID and handle.
func (s *MonitorSession[T]) QueryMapVersion(ctx context.Context, transaction uint64, what string, refuse func(error) error) error {
	switch what {
	case "osdmap", "monmap", "mdsmap", "fsmap":
	default: // Monitor::handle_get_version answers no other name.
		return s.request(ctx, message.Message{}, fmt.Errorf("%w: unsupported map name", ceph.ErrDaemonClientContent), refuse)
	}
	m := mon.MonGetVersion(transaction, what)
	m.Transaction = transaction
	return s.request(ctx, m, nil, refuse)
}

func (s *MonitorSession[T]) fsid() ceph.FSID {
	s.daemon.Lock()
	defer s.daemon.Unlock()
	return s.daemon.FSIDLocked()
}

// MonitorReply is the decoded form of a message every daemon role's MON
// session can receive; exactly one field is set.
type MonitorReply struct {
	Command    *cephmon.MonCommandReply
	MapVersion *cephmon.MapVersion
	LogAck     *cephmon.LogAck
	Config     map[string]string
}

// DecodeMonitorReply decodes shared MON messages. QueryMapVersion sends the TID as the handle, so a version reply
// whose handle is not its TID, or whose range is inverted, is refused.
func DecodeMonitorReply(m message.Message, limit uint32) (r MonitorReply, err error) {
	switch m.Type {
	case ceph.LogAckMessage:
		var a cephmon.LogAck
		if a, err = mon.DecodeLogAck(m, limit); err == nil {
			r.LogAck = &a
		}
	case ceph.ConfigMessage:
		r.Config, err = mon.DecodeConfig(m, limit)
	case ceph.MonCommandReplyMessage:
		var c ceph.Result
		if c, err = command.CommandReply(m, limit); err == nil {
			r.Command = &cephmon.MonCommandReply{Result: c.Code, Status: c.Message}
		}
	case ceph.MonGetVersionReplyMessage:
		var v mon.MonGetVersionReplyResult
		if v, err = mon.DecodeMonGetVersionReply(m, limit); err == nil {
			if v.Handle != m.Transaction || v.Oldest > v.Newest {
				return r, fmt.Errorf("%w: map version reply handle %d for TID %d, range %d..%d", message.ErrFrame, v.Handle, m.Transaction, v.Oldest, v.Newest)
			}
			r.MapVersion = &cephmon.MapVersion{Newest: v.Newest, Oldest: v.Oldest}
		}
	default:
		err = fmt.Errorf("%w: type %d is not a shared MON reply", message.ErrFrame, m.Type)
	}
	return r, err
}
