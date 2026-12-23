package mgr

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrPeerExpired marks a drained or refused operation on an ended MGR or OSD
// session. The error also wraps the cause and messenger.ErrNotSent.
var ErrPeerExpired = errors.New("ceph: MGR peer session ended")

func peerExpired(err error) error { return fmt.Errorf("%w: %w", ErrPeerExpired, daemon.NotSent(err)) }

// ErrInboundOverflow ends an overflowing dialed MGR session. On the MON
// channel it ends the daemon. Both paths match messenger.ErrLimitExceeded.
// Accepted messages still drain through Next.
var ErrInboundOverflow = fmt.Errorf("ceph: MGR inbound queue exceeded: %w", messenger.ErrLimitExceeded)

// ManagerMessage owns the raw segments of one message from the active MGR.
// Configure and Close identify decoded MMgrConfigure and MMgrClose messages.
type ManagerMessage struct {
	Generation                   uint64
	Type, Version, CompatVersion uint16
	Front, Middle, Data          []byte
	Configure                    *mgrservice.Configure
	Close                        bool
}

// ManagerSession is one daemon-owned connection to a MGR.
type ManagerSession interface {
	presence.Manager[ManagerMessage]
}

// DialManager tries the supplied msgr2 addresses with the daemon's MGR
// ticket and global ID. The unbound connector advertises the MGR peer
// mask (0x2a00040010808036) and requires only MSG_ADDR2. The context
// bounds setup. The caller owns Close, open, reporting and redial after
// loss or failover. A stock active may send configure and then disconnect
// until it loads the standby's metadata from the MON. Without hostname
// on the registering beacon the active discards that metadata.
// Malformed configure or close messages end this session.
// If Daemon.Close interrupts setup, the error matches messenger.ErrClosed.
func (d *Daemon) DialManager(ctx context.Context, dial presence.ManagerDial) (ManagerSession, error) {
	id := d.Identity()
	role := daemoncore.ManagerRole[ManagerMessage]{
		Name: id.Name,
		Identity: policy.DaemonIdentity{
			EntityType: uint8(ceph.EntityTypeMgr), ID: id.GlobalID,
			Instance: d.instance, Unbound: true,
			Supported: policy.MgrMgrPeerFeatures, Required: policy.MgrMgrPeerRequiredFeatures,
		},
		Generation: func() uint64 { return d.generations.Add(1) },
		Receive:    d.managerDelivery,
		Expire:     peerExpired,
	}
	s, err := daemoncore.DialManager(ctx, d.core, role, dial)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (d *Daemon) managerDelivery(gen uint64, limit uint32) daemoncore.Delivery {
	return daemoncore.QueueDelivery(d.inboundLimit, func(m message.Message) (ManagerMessage, error) {
		out := ManagerMessage{Generation: gen, Type: m.Type, Version: m.Version, CompatVersion: m.CompatVersion, Front: slices.Clone(m.Front), Middle: slices.Clone(m.Middle), Data: slices.Clone(m.Data)}
		switch m.Type {
		case ceph.MgrConfigureMessage:
			c, err := mgr.DecodeMgrConfigure(m, limit)
			if err != nil {
				return ManagerMessage{}, err
			}
			out.Configure = &mgrservice.Configure{StatsPeriod: time.Duration(c.StatsPeriod) * time.Second, StatsThreshold: c.StatsThreshold, Extension: c.Extension}
		case ceph.MgrCloseMessage:
			if _, _, err := mgr.DecodeMgrClose(m, limit); err != nil {
				return ManagerMessage{}, err
			}
			out.Close = true
		}
		return out, nil
	}, func() error { return ErrInboundOverflow })
}
