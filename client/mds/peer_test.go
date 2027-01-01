package mds

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type mdsTestPeer struct {
	mode     uint32
	conn     net.Conn
	writer   *transport.Writer
	requests chan message.Message
	done     chan struct{}
	errors   chan error
	mu       sync.Mutex
	seq      uint64
	client   *mdsTestClientConn
	// Only standalone ACK frames count here. A message's piggyback ACK
	// does not prove that the client's separately queued ACK has drained.
	ackMu               sync.Mutex
	ackedServerSequence atomic.Uint64
	ackChanged          chan struct{} // guarded by mu; allocated only for ACK waiters
	// sessions admits MClientSession messages for CephFS session tests.
	sessions atomic.Bool
	// cephfs selects the CephFS profile handshake and admits request and
	// client capability/lease messages.
	cephfs bool
	// serverFeatures overrides the features advertised in ServerIdent.
	serverFeatures uint64
	credential     []byte
	// rank is the active rank reported in ServerIdent.
	rank uint64
	// reconnect answers SESSION_RECONNECT (see peerConfig.reconnect).
	reconnect func(transport.Frame) (transport.Tag, []byte)
	// clientAddresses and clientGlobalSeq observe a fresh ClientIdent.
	clientAddresses func([]ceph.Address)
	clientGlobalSeq func(uint64)
	// payload may rewrite each frame the peer sends during setup.
	payload func(transport.Tag, []byte) []byte
}

type mdsTestWritePause struct{ started, release chan struct{} }

type mdsTestClientConn struct {
	net.Conn
	mu    sync.Mutex
	pause *mdsTestWritePause
}

func (c *mdsTestClientConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	pause := c.pause
	c.pause = nil
	c.mu.Unlock()
	if pause != nil {
		close(pause.started)
		<-pause.release
	}
	return c.Conn.Write(p)
}

func (p *mdsTestPeer) pauseNextClientWrite() *mdsTestWritePause {
	pause := &mdsTestWritePause{started: make(chan struct{}), release: make(chan struct{})}
	p.client.mu.Lock()
	p.client.pause = pause
	p.client.mu.Unlock()
	return pause
}

// OPEN can be acknowledged by either RENEWCAPS or a standalone frame.
// Keep this lock independent of the peer writer, which may be blocked in Send.
func (p *mdsTestPeer) observeACK(seq uint64) {
	p.ackMu.Lock()
	defer p.ackMu.Unlock()
	if seq <= p.ackedServerSequence.Load() {
		return
	}
	p.ackedServerSequence.Store(seq)
	if p.ackChanged != nil {
		close(p.ackChanged)
		p.ackChanged = nil
	}
}

func (p *mdsTestPeer) waitForACK(ctx context.Context, sequence uint64) error {
	for {
		p.ackMu.Lock()
		if p.ackedServerSequence.Load() >= sequence {
			p.ackMu.Unlock()
			return nil
		}
		if p.ackChanged == nil {
			p.ackChanged = make(chan struct{})
		}
		changed := p.ackChanged
		p.ackMu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-p.done:
			return errors.New("MDS peer ended before the requested ACK")
		}
	}
}

func (p *mdsTestPeer) serve() {
	defer close(p.done)
	defer cleanuptest.Close(p.conn)
	_ = p.conn.SetDeadline(time.Now().Add(3 * time.Second))
	r, w, err := clienttest.Authenticate(p.conn, clienttest.Peer{Role: 2, Credential: p.credential, Mode: p.mode, ID: p.rank, CephFS: p.cephfs, ServerFeatures: p.serverFeatures, Reconnect: p.reconnect, ClientAddresses: p.clientAddresses, ClientGlobalSeq: p.clientGlobalSeq, Payload: p.payload})
	if err != nil {
		p.errors <- err
		return
	}
	p.writer = w
	for {
		frame, err := r.Read()
		if err != nil {
			return
		}
		if frame.Tag == transport.Keepalive {
			p.mu.Lock()
			err = w.Write(transport.Frame{Tag: transport.KeepaliveAck, Segments: frame.Segments})
			p.mu.Unlock()
			if err != nil {
				return
			}
			continue
		}
		if frame.Tag == transport.Ack {
			if len(frame.Segments) != 1 || len(frame.Segments[0]) != 8 {
				p.errors <- errors.New("MDS peer received malformed ACK")
				return
			}
			p.observeACK(binary.LittleEndian.Uint64(frame.Segments[0]))
			continue
		}
		if frame.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(frame)
		if err != nil {
			p.errors <- err
			return
		}
		p.observeACK(m.AckSequence)
		// A command-only client opens no filesystem client session. Session OPEN, map selection
		// or any other MDS message would violate the command-only contract.
		cephfsType := m.Type == ceph.ClientMetricsMessage || m.Type == ceph.ClientReconnectMessage || m.Type == ceph.ClientRequestMessage || m.Type == ceph.ClientCapsMessage || m.Type == ceph.ClientLeaseMessage || m.Type == ceph.ClientCapReleaseMessage
		if m.Type != ceph.TellCommandMessage && (m.Type != ceph.ClientSessionMessage && m.Type != ceph.ClientReclaimMessage || !p.sessions.Load()) && (!cephfsType || !p.cephfs) {
			p.errors <- fmt.Errorf("MDS command transport unexpectedly sent message %d", m.Type)
			return
		}
		select {
		case p.requests <- m:
		case <-p.done:
			return
		}
	}
}

func (p *mdsTestPeer) next(t *testing.T) message.Message {
	t.Helper()
	select {
	case m := <-p.requests:
		return m
	case err := <-p.errors:
		t.Fatal("MDS peer rejected the public transport", err)
	case <-p.done:
		select {
		case err := <-p.errors:
			t.Fatal("MDS peer rejected the public transport", err)
		default:
			t.Fatal("MDS peer closed before a command arrived")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("MDS command did not arrive")
	}
	return message.Message{}
}

func (p *mdsTestPeer) send(t *testing.T, m message.Message) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq++
	m.Sequence = p.seq
	m.Priority = 127
	if err := p.writer.Write(transport.MessageFrame(m)); err != nil {
		t.Fatal("MDS peer could not send reply", err)
	}
}

func (p *mdsTestPeer) reply(t *testing.T, request message.Message, code int32, text string, data []byte) {
	t.Helper()
	e := wire.Encoder{}
	e.U32(uint32(code))
	e.String(text)
	p.send(t, message.Message{Type: ceph.TellCommandReplyMessage, Version: 1, CompatVersion: 1, Transaction: request.Transaction, Front: e.Data, Data: data})
}

func mdsMockMonitor(conn net.Conn) error {
	return mdsMockMonitorID(conn, 42)
}

func mdsMockMonitorID(conn net.Conn, id uint64) error {
	return mdsMockMonitorServices(conn, id, ceph.EntityTypeAuth|ceph.EntityTypeMgr|ceph.EntityTypeMDS)
}

func mdsMockMonitorServices(conn net.Conn, id uint64, services uint32) error {
	return clienttest.MDSMonitor(conn, clienttest.Peer{Role: 1, ClientID: id, Services: services})
}

func mdsTestOpen(t *testing.T) (*control.Client, *Connection, *mdsTestPeer, context.Context, *atomic.Uint32) {
	t.Helper()
	return mdsTestOpenMode(t, messenger.SecureMode)
}

func mdsTestOpenMode(t *testing.T, mode messenger.ConnectionMode) (*control.Client, *Connection, *mdsTestPeer, context.Context, *atomic.Uint32) {
	t.Helper()
	c, peers, ctx, dials := mdsTestClient(t, mode)
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
	if err != nil {
		select {
		case peer := <-peers:
			select {
			case cause := <-peer.errors:
				t.Fatal("public MDS fresh transport failed", err, cause)
			default:
			}
		default:
		}
		t.Fatal("public OpenMDS failed", err)
	}
	select {
	case peer := <-peers:
		return c, m, peer, ctx, dials
	case <-ctx.Done():
		t.Fatal("MDS dial did not create a peer", ctx.Err())
	}
	return nil, nil, nil, nil, nil
}

func mdsTestClient(t *testing.T, mode messenger.ConnectionMode) (*control.Client, <-chan *mdsTestPeer, context.Context, *atomic.Uint32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	options := controltest.Options(t, 20, [16]byte{1})
	options.EnableMDS, options.MaxMDSConnections, options.ConnectionMode = true, 1, mode
	peers := make(chan *mdsTestPeer, 16)
	var dials atomic.Uint32
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		clientPipe, server := net.Pipe()
		client := &mdsTestClientConn{Conn: clientPipe}
		if endpoint == "192.0.2.1:6805" {
			dials.Add(1)
			peer := &mdsTestPeer{mode: uint32(mode), conn: server, client: client, requests: make(chan message.Message, 64), done: make(chan struct{}), errors: make(chan error, 1)}
			peers <- peer
			go peer.serve()
		} else {
			clienttest.MDSMonitorUntilDisconnect(t, server, clienttest.Peer{Role: 1, Mode: uint32(mode), Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeMDS})
		}
		return client, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal("public Dial with MDS service selection failed", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, peers, ctx, &dials
}

type mdsCommandOutcome struct {
	result CommandResult
	err    error
}

func mdsStartCommand(m *Connection, ctx context.Context) <-chan mdsCommandOutcome {
	done := make(chan mdsCommandOutcome, 1)
	go func() {
		r, e := m.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"raw test"}`), Input: []byte{0, 255}})
		done <- mdsCommandOutcome{r, e}
	}()
	return done
}
func mdsAwaitOutcome(t *testing.T, ctx context.Context, done <-chan mdsCommandOutcome) mdsCommandOutcome {
	t.Helper()
	select {
	case got := <-done:
		return got
	case <-ctx.Done():
		t.Fatal("MDS command did not complete", ctx.Err())
		return mdsCommandOutcome{}
	}
}
func mdsNextPeer(t *testing.T, ctx context.Context, peers <-chan *mdsTestPeer) *mdsTestPeer {
	t.Helper()
	select {
	case peer := <-peers:
		return peer
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}
