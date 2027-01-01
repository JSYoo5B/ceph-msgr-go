package osd

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/objectsession"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ObjectRequest carries an OSD's own v6 request. Operations admits
// Read, AssertVersion, ListSnapshots, Call, Delete and CopyFrom.
// CopyGet appends COPY_GET after an optional AssertVersion. CopyGetFlags
// supplies its fadvise flags. Flush and MapSnapClone affect the source
// request. CopyFromFlush sets the independent FLUSH bit on COPY_FROM.
// Supply the activation epoch as ClientIncarnation (zero before activation).
type ObjectRequest struct {
	osdclient.Request
	CopyGet                            *cephosd.CopyGet
	CopyGetFlags                       osdclient.OperationFlags
	Flush, MapSnapClone, CopyFromFlush bool
}

// ObjectReply owns the response. CopyGet includes the request history
// when the OSD returns it with a missing-object error.
// The OSD objecter omits RETURNVEC. A committed write returns an overall
// result of zero even for a positive method result. It returns no method
// output or other operation data, even when the reported lengths are nonzero.
type ObjectReply struct {
	osdclient.Reply
	CopyGet *cephosd.CopyData
}

// ObjectSession is a concurrent, lossy connection from an OSD's unbound
// objecter to a stock public peer. Daemon shutdown also closes it.
type ObjectSession struct {
	session *objectsession.Session[ControlMessage]
}

func (r *presenceRole) objectRole(instance *messenger.Instance) objectsession.Role[ControlMessage] {
	return objectsession.Role[ControlMessage]{Identity: func() policy.DaemonIdentity {
		return policy.DaemonIdentity{Unbound: true, UnboundLossy: true, EntityType: uint8(ceph.EntityTypeOSD), ID: uint64(r.id), Instance: instance, Supported: policy.OSDObjecterFeatures | r.osdCrush, Required: policy.OSDObjecterRequiredFeatures}
	}, Expire: osdPeerExpired, Deliver: func(gen uint64, limit uint32) daemoncore.Inbox[ControlMessage] {
		return daemoncore.QueueDelivery(r.maxInboundBytes, func(m message.Message) (ControlMessage, error) {
			if m.Type == ceph.OSDBackoffMessage {
				out := rawOSDControl(m, uint8(ceph.EntityTypeOSD), gen)
				var err error
				out.Backoff, err = decodeClientBackoff(m, gen, limit)
				return out, err
			}
			return decodeOSDControl(m, uint8(ceph.EntityTypeOSD), gen, limit)
		}, func() error { return ErrInboundOverflow })
	}}
}

// OpenOSD opens an OSD session to target, an OSD the consumer chose from
// its own OSDMap: target.ID must be the OSD's number, which its SERVER_IDENT
// must name, and target.Address its msgr2 public address with the nonce the
// OSDMap lists (v2:ip:port/nonce): the OSD drops a session whose target
// address is not one of its own. ctx bounds setup only. The daemon needs
// an OSD service ticket from the MON. The OSD checks pool permissions
// per request. Setup returns peer identity and authentication errors.
// If Daemon.Close interrupts setup, the error matches messenger.ErrClosed.
func (m *Daemon) OpenOSD(ctx context.Context, target osdclient.Target) (*ObjectSession, error) {
	session, err := m.objects.Open(ctx, target)
	if err != nil {
		return nil, err
	}
	return &ObjectSession{session}, nil
}

// Target is the OSD this session was opened to.
func (s *ObjectSession) Target() osdclient.Target { return s.session.Target() }

// MessengerName is the numeric name the session presented.
func (s *ObjectSession) MessengerName() uint64 { return s.session.MessengerName() }

// Generation is the session's local open count across the daemon's OSD
// sessions.
func (s *ObjectSession) Generation() uint64 { return s.session.Generation() }

// Features are the session's negotiated features.
func (s *ObjectSession) Features() uint64 { return s.session.Features() }

// Done is closed once the session has ended; Err is then its cause.
func (s *ObjectSession) Done() <-chan struct{} { return s.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (s *ObjectSession) Err() error { return s.session.Err() }

// Next returns the oldest undelivered inbound message that answered no
// request (Peer is OSD; maps and backoffs are decoded). After the session ended
// and its queue drained it returns ErrPeerExpired with the cause. ctx
// bounds only this wait.
func (s *ObjectSession) Next(ctx context.Context) (ControlMessage, error) {
	return s.session.Next(ctx)
}

// Close ends the session and joins its workers. A request whose frame
// write had started ends with a messenger.OutcomeUnknownError.
func (s *ObjectSession) Close() error {
	return s.session.Close()
}

// Request sends once. The caller owns routing, redirect handling and
// retries. A local refusal wraps messenger.ErrNotSent. Loss or cancellation
// after writing starts can return a messenger.OutcomeUnknownError.
// A negative OSD result returns the reply and an osdclient.Error.
func (s *ObjectSession) Request(ctx context.Context, r ObjectRequest) (ObjectReply, error) {
	var out ObjectReply
	if err := ctx.Err(); err != nil {
		return out, daemon.NotSent(err)
	}
	if err := r.check(); err != nil {
		return out, daemon.NotSent(err)
	}
	reply, err := s.session.RequestWith(ctx, r.Request, r.adjust)
	out.Reply = reply
	var server *osdclient.Error
	if r.CopyGet != nil && len(reply.Operations) > 0 && (err == nil || errors.As(err, &server)) {
		last := reply.Operations[len(reply.Operations)-1]
		if uint16(last.Code) == osdproto.OpCopyGet && len(last.Data) > 0 {
			// ValidateReply already checked this exact payload.
			data, decodeErr := osdproto.DecodeCopyData(last.Data)
			if decodeErr != nil {
				return out, decodeErr
			}
			out.CopyGet = &data
		}
	}
	return out, err
}

func (r ObjectRequest) check() error {
	n := len(r.Operations)
	if r.Placement != nil || r.Resubmit != nil || r.RetryAttempt != 0 || n > osdproto.MaxOperations || r.CopyGet == nil && (n == 0 || r.CopyGetFlags != 0) || r.CopyGet != nil && n > 1 {
		return osdproto.ErrRequest
	}
	copyFrom := false
	for _, op := range r.Operations {
		switch op.Code {
		case osdclient.Read, osdclient.AssertVersion, osdclient.ListSnapshots, osdclient.Call, osdclient.Delete:
		case osdclient.CopyFrom:
			copyFrom = true
		default:
			return fmt.Errorf("%w: unsupported objecter opcode %#x", cephosd.ErrOperation, op.Code)
		}
	}
	if r.CopyFromFlush && !copyFrom {
		return osdproto.ErrRequest
	}
	return nil
}

func (r ObjectRequest) adjust(in *osdproto.Request) {
	in.Objecter = true
	in.IgnoreCache, in.IgnoreOverlay = r.IgnoreCache, r.IgnoreOverlay
	in.Flush, in.MapSnapClone = r.Flush, r.MapSnapClone
	if r.CopyGet != nil {
		in.Operations = append(in.Operations, osdproto.Operation{Code: osdproto.OpCopyGet, Flags: uint32(r.CopyGetFlags), CopyGet: *r.CopyGet})
	}
	if r.CopyFromFlush {
		for i := range in.Operations {
			if in.Operations[i].Code == ceph.OSDOpCopyFrom {
				in.Operations[i].CopyFrom.Flush = true
			}
		}
	}
}
