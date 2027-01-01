package mds

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// ErrPeerExpired refuses a send through an MDS-role MGR or OSD session
// that has ended, wrapping messenger.ErrNotSent and the session's cause; Next of an
// ended MDS peer or CLIENT session returns it wrapping
// the cause.
var ErrPeerExpired = errors.New("ceph: MDS role peer session ended")

func mdsPeerExpired(cause error) error {
	return fmt.Errorf("%w: %w", ErrPeerExpired, daemon.NotSent(cause))
}

// ManagerSession is one connection to a MGR. The daemon closes it on failure or shutdown.
//
// DialManager connects to the active MGR the consumer names,
// with a CephX MGR service authorizer from the daemon's tickets,
// presenting HELLO entity type MDS, the daemon's messenger name and address
// vector, under the lossy_client policy a stock MDS's MgrClient uses; it
// requires SERVER_IDENT to name the MGR global ID the consumer gave. A
// stock MGR closes the session of a daemon whose metadata it has not
// loaded yet and fetches it ("mds metadata", which the MON keeps from the
// boot beacon's sys_info), expecting a reconnect (DaemonServer::handle_open
// and handle_report); reconnecting is the consumer's. Nothing is sent on
// the consumer's behalf: no MMgrOpen, no periodic report, no reconnection,
// and no MMgrClose, which a stock MgrClient sends only for a service daemon
// (MgrClient::shutdown). Inbound MMgrConfigure and MMgrClose are decoded;
// every other message is delivered raw, in order, bounded by
// MaxInboundBytes; overflow ends that session with ErrInboundOverflow.
//
// The MDS messenger, which accepts MGR command peers, CLIENT sessions and
// MDS-peer sessions, is Daemon.Serve.
type ManagerSession interface {
	presence.Manager[ControlMessage]
}

// DialManager tries the supplied msgr2 addresses in order with this daemon's
// tickets. The context bounds setup only. The caller owns Close and any reconnect.
// If Daemon.Close interrupts setup, the error matches messenger.ErrClosed.
func (m *Daemon) DialManager(ctx context.Context, dial presence.ManagerDial) (ManagerSession, error) {
	role := daemoncore.ManagerRole[ControlMessage]{Name: m.Identity().Name, Identity: m.role.identity(policy.MDSMgrFeatures, policy.MDSMgrRequiredFeatures), Expire: mdsPeerExpired, Generation: func() uint64 { return m.generations.Add(1) }, Receive: m.managerDelivery}
	session, err := daemoncore.DialManager(ctx, m.core, role, dial)
	if err != nil {
		return nil, err
	}
	return session, nil
}
func (m *Daemon) managerDelivery(gen uint64, limit uint32) daemoncore.Inbox[ControlMessage] {
	return daemoncore.QueueDelivery(m.role.maxInboundBytes, func(msg message.Message) (ControlMessage, error) {
		return decodeMDSControl(msg, uint8(ceph.EntityTypeMgr), gen, 0, limit)
	}, func() error { return ErrInboundOverflow })
}
