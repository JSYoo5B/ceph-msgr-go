package mgr

import (
	"context"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/objectsession"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func (d *Daemon) osdRole() objectsession.Role[struct{}] {
	return objectsession.Role[struct{}]{
		Identity: func() policy.DaemonIdentity {
			return policy.DaemonIdentity{EntityType: uint8(ceph.EntityTypeMgr), ID: d.Identity().GlobalID,
				Instance: d.instance, Unbound: true, Supported: policy.MGROSDFeatures, Required: policy.MGROSDRequiredFeatures}
		},
		Deliver: func(uint64, uint32) daemoncore.Inbox[struct{}] {
			return daemoncore.Inbox[struct{}]{Deliver: func(message.Message) error { return nil }}
		},
		Expire: peerExpired,
	}
}

// OSDSession is one MGR command connection. Its methods are safe for concurrent use.
// The caller closes it. Closing the daemon also ends all its sessions.
type OSDSession struct {
	session *objectsession.Session[struct{}]
}

// OpenOSD authenticates with the daemon's OSD service ticket. Supply the OSD
// number and numeric v2 public address including the nonce from the OSDMap.
// A different server number fails with messenger.ErrPeerIdentity. The peer
// must accept the MGR command feature mask. ctx bounds setup only.
//
// Keep one session per OSD and share it across concurrent commands. A stock
// OSD can replace the earlier connection when this daemon opens another at
// the same address, even if the new call returns messenger.ErrPeerIdentity.
// The OSD can close the old connection before sending SERVER_IDENT. Commands
// whose writes started on that connection may return a
// messenger.OutcomeUnknownError. Later commands on it return ErrPeerExpired.
func (d *Daemon) OpenOSD(ctx context.Context, target osd.Target) (*OSDSession, error) {
	s, err := d.osds.Open(ctx, target)
	if err != nil {
		return nil, err
	}
	return &OSDSession{s}, nil
}

// Command sends one raw MCommand without a pgid. The caller owns the result,
// including output on a negative code returned as a ceph.CommandError.
// The OSD requires allow-all OSD capabilities. ctx bounds admission and waiting.
// Pre-write failures match messenger.ErrNotSent and a dead session also matches
// ErrPeerExpired. Loss or cancellation after writing starts returns a
// messenger.OutcomeUnknownError. No command is replayed.
func (s *OSDSession) Command(ctx context.Context, input ceph.Command) (osd.CommandResult, error) {
	return s.session.Command(ctx, input, nil)
}

// PGCommand sends one tell with the same ownership and outcomes as Command.
// The caller must name this OSD as primary and supply the canonical decimal
// pool and hexadecimal seed in JSON pgid. A mismatch returns osd.ErrCommandTarget
// before sending. The caller handles map changes and EAGAIN.
func (s *OSDSession) PGCommand(ctx context.Context, pg osd.CommandPG, input ceph.Command) (osd.CommandResult, error) {
	return s.session.Command(ctx, input, &pg)
}

// Target returns the OSD selected by the caller.
func (s *OSDSession) Target() osd.Target { return s.session.Target() }

// Generation counts successful OSD handshakes across this daemon.
func (s *OSDSession) Generation() uint64 { return s.session.Generation() }

// Features returns the negotiated Messenger features.
func (s *OSDSession) Features() uint64 { return s.session.Features() }

// Done closes when the session ends.
func (s *OSDSession) Done() <-chan struct{} { return s.session.Done() }

// Err returns the terminal error or nil while connected.
func (s *OSDSession) Err() error { return s.session.Err() }

// Close ends the connection and joins its workers. Started writes may have unknown outcomes.
func (s *OSDSession) Close() error { return s.session.Close() }
