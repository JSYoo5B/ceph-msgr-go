package daemoncore

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// DialService authenticates one lossy service connection. Resolve the
// local identity after dialing so a rank change during setup is visible.
func (d *Daemon) DialService(ctx context.Context, address ceph.Address, service uint32, peerID uint64, identity func() policy.DaemonIdentity) (*messenger.Transport, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := d.Terminal(); err != nil {
		return nil, err
	}
	if address.Type != ceph.AddressMsgr2 || !address.Endpoint.IsValid() {
		return nil, errors.New("ceph: a service peer needs a msgr2 address with an endpoint")
	}
	authorizer, err := d.Ticket().Authorizer(service)
	if err != nil {
		return nil, err
	}
	options := d.options
	linked, cancel := context.WithTimeout(ctx, options.ConnectTimeout)
	defer cancel()
	defer context.AfterFunc(d.ctx, cancel)()
	conn, err := options.DialContext(linked, "tcp", connect.DialAddress(address))
	if err != nil {
		return nil, d.DialError(err)
	}
	transport, err := policy.HandshakeDaemon(linked, conn, policy.DialOptions{Target: address, Role: uint8(service), PeerID: policy.PeerID(peerID), Auth: policy.ServiceAuth{Authorizer: authorizer}, Mode: connect.Mode(options.ConnectionMode), Limit: options.MaxFrameSize, Timeout: options.ConnectTimeout}, identity())
	if err != nil {
		return nil, d.DialError(err)
	}
	return transport, nil
}

// StartService takes ownership even if shutdown wins registration.
func (d *Daemon) StartService(tr *messenger.Transport, config messenger.Config) (*messenger.Session, error) {
	config.WriteTimeout = d.options.ConnectTimeout
	config.KeepaliveInterval = d.options.KeepaliveInterval
	config.KeepaliveTimeout = d.options.KeepaliveTimeout
	s := messenger.New(tr, config)
	if !d.adopt(s) {
		s.Fail(messenger.ErrClosed)
		s.Wait()
		return nil, messenger.ErrClosed
	}
	return s, nil
}
