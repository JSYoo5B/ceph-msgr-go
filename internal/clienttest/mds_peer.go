package clienttest

import (
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ErrSessionNotResumed is the failure of Authenticate when its Reconnect
// answered a SESSION_RECONNECT without resuming the session.
var ErrSessionNotResumed = errors.New("mock MDS answered SESSION_RECONNECT without resuming")

// MDSMonitor is the synthetic MON, with a fixed FSID and a default release of 20. It accepts
// only MON handshake options, sends a MonMap and an MgrMap, answers keepalives and
// answers every MON command with an empty success.
func MDSMonitor(conn net.Conn, cfg Peer) error {
	defer cleanuptest.Close(conn)
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if cfg.Role != 1 {
		return errors.New("MDS monitor requires MON role")
	}
	release := cfg.Release
	if release == 0 {
		release = ceph.ReleaseTentacle
	}
	if release < ceph.ReleaseQuincy || release > ceph.ReleaseUmbrella {
		return fmt.Errorf("unsupported synthetic MDS monitor release %d", release)
	}
	cfg.Release = 0
	p := Profile(release)
	if cfg.ServerFeatures == 0 {
		cfg.ServerFeatures = p.Supported
	}
	r, w, err := Authenticate(conn, cfg)
	if err != nil {
		return err
	}
	var seq uint64
	send := func(m message.Message) error {
		seq++
		m.Sequence, m.Priority, m.Version, m.CompatVersion = seq, 127, 1, 1
		return w.Write(transport.MessageFrame(m))
	}
	if err := send(message.Message{Type: ceph.MonMapMessage, Front: MonMap(release, [16]byte{1})}); err != nil {
		return err
	}
	if err := send(message.Message{Type: ceph.MgrMapMessage, Front: p.Manager(1, 99, 6800)}); err != nil {
		return err
	}
	for {
		frame, err := r.Read()
		if err != nil {
			return err
		}
		if frame.Tag == transport.Keepalive {
			if err := w.Write(transport.Frame{Tag: transport.KeepaliveAck, Segments: frame.Segments}); err != nil {
				return err
			}
			continue
		}
		if frame.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(frame)
		if err != nil {
			return err
		}
		if m.Type == ceph.SubscribeMessage {
			continue
		}
		if m.Type != ceph.MonCommandMessage {
			return fmt.Errorf("unexpected MON message %d", m.Type)
		}
		e := wire.Encoder{}
		codec.PaxosPrefix(&e, 0)
		e.U32(0)
		e.String("MON barrier")
		e.U32(0)
		if err := send(message.Message{Type: ceph.MonCommandReplyMessage, Transaction: m.Transaction, Front: e.Data}); err != nil {
			return err
		}
	}
}

// MDSMonitorUntilDisconnect serves a test that observes only the client's result.
func MDSMonitorUntilDisconnect(t testing.TB, conn net.Conn, cfg Peer) {
	peertest.Run(t, conn, func() error { return MDSMonitor(conn, cfg) })
}
