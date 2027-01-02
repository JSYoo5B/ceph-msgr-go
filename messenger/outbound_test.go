package messenger

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/payload"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// writeCounter counts the writes that reach the connection.
type writeCounter struct {
	net.Conn
	writes atomic.Int64
}

func (c *writeCounter) Write(p []byte) (int, error) { c.writes.Add(1); return c.Conn.Write(p) }

// stalledSession is a session whose writer is inside the write of its first
// message, so everything queued next is available to it at once.
type stalledSession struct {
	*Session
	conn   *writeCounter
	peer   net.Conn
	reader *transport.Reader
	first  chan error
}

func stallSession(t *testing.T, config Config) *stalledSession {
	t.Helper()
	client, peer := net.Pipe()
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	conn := &writeCounter{Conn: client}
	config.Replies = testReplies
	if config.WriteTimeout == 0 {
		config.WriteTimeout = 5 * time.Second
	}
	s := &stalledSession{conn: conn, peer: peer, first: make(chan error, 1)}
	s.Session = New(&Transport{Conn: conn, reader: transport.NewReader(conn, 0), writer: transport.NewWriter(conn, 0)}, config)
	t.Cleanup(func() { s.Fail(ErrClosed); _ = peer.Close(); s.Wait() })
	s.Start()
	go func() {
		s.first <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("first")})
	}()
	prefix := make([]byte, 16)
	if _, err := io.ReadFull(peer, prefix); err != nil {
		t.Fatal(err)
	}
	s.reader = transport.NewReader(io.MultiReader(bytes.NewReader(prefix), peer), 0)
	return s
}

// deliver queues one message behind the stalled write.
func (s *stalledSession) deliver(t *testing.T, ctx context.Context, front []byte) *request {
	t.Helper()
	r, err := s.queueDelivery(ctx, message.Message{Type: ceph.TellCommandReplyMessage, Front: front})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// releaseFirst lets the first message through.
func (s *stalledSession) releaseFirst(t *testing.T) {
	t.Helper()
	if m := readRequest(t, s.reader); string(m.Front) != "first" {
		t.Fatal("first message", m)
	}
	if err := peertest.Receive(t, s.first); err != nil {
		t.Fatal(err)
	}
}

// TestQueuedSmallFramesShareOneWrite queues messages, a keepalive answer and
// an acknowledgement. They leave in one write with ordered sequences. No
// Deliver reports success before the peer took the whole write.
func TestQueuedSmallFramesShareOneWrite(t *testing.T) {
	s := stallSession(t, Config{})
	canceled, cancel := context.WithCancel(context.Background())
	var delivered []*request
	for i := range byte(4) {
		delivered = append(delivered, s.deliver(t, context.Background(), []byte{i}))
	}
	skipped := s.deliver(t, canceled, []byte("canceled"))
	cancel()
	if err := s.control(transport.Frame{Tag: transport.KeepaliveAck, Segments: [][]byte{make([]byte, 8)}}); err != nil {
		t.Fatal(err)
	}
	s.received.Store(7)
	s.ack <- struct{}{}
	s.releaseFirst(t)

	var messages, controls int
	for messages+controls < len(delivered)+1 {
		for i, r := range delivered {
			if len(r.delivered) != 0 {
				t.Fatal("message", i, "was reported written while the write was in progress")
			}
		}
		f, err := s.reader.Read()
		if err != nil {
			t.Fatal(err)
		}
		if f.Tag != transport.Message {
			if f.Tag != transport.KeepaliveAck {
				t.Fatal("redundant control", f.Tag)
			}
			controls++
			continue
		}
		m, err := transport.DecodeMessage(f)
		if err != nil || m.AckSequence != 7 || m.Sequence != uint64(messages+2) || !bytes.Equal(m.Front, []byte{byte(messages)}) {
			t.Fatal("message out of order", m, err)
		}
		messages++
	}
	for _, r := range delivered {
		if err := peertest.Receive(t, r.delivered); err != nil {
			t.Fatal(err)
		}
	}
	if err := peertest.Receive(t, skipped.delivered); !errors.Is(err, ErrNotSent) || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled message", err)
	}
	if n := s.conn.writes.Load(); n != 2 {
		t.Fatal("queued frames took", n-1, "writes")
	}
}

// TestSkippedMessagesDoNotDelayHeldFrames keeps the queue full of messages that
// BeforeWrite refuses. They add nothing to the joined write, which must still
// carry the accepted message and the keepalive answer out.
func TestSkippedMessagesDoNotDelayHeldFrames(t *testing.T) {
	const refused = 99
	var s *stalledSession
	queue := func() error {
		_, err := s.queueDelivery(context.Background(), message.Message{Type: refused})
		return err
	}
	s = stallSession(t, Config{BeforeWrite: func(m message.Message) error {
		if m.Type != refused {
			return nil
		}
		return errors.Join(ErrLimitExceeded, queue()) // The write loop just freed this slot.
	}})
	held := s.deliver(t, context.Background(), []byte("held"))
	if err := s.control(transport.Frame{Tag: transport.KeepaliveAck, Segments: [][]byte{make([]byte, 8)}}); err != nil {
		t.Fatal(err)
	}
	if err := queue(); err != nil {
		t.Fatal(err)
	}
	s.releaseFirst(t)
	seen := map[transport.Tag]bool{}
	for len(seen) < 2 {
		f, err := s.reader.Read()
		if err != nil {
			t.Fatal("held frames did not leave", seen, err)
		}
		seen[f.Tag] = true
	}
	if err := peertest.Receive(t, held.delivered); err != nil || !seen[transport.Message] || !seen[transport.KeepaliveAck] {
		t.Fatal("held frames", seen, err)
	}
}

// TestJoinedWriteFailureIsUnknownForEveryStartedMessage breaks the connection
// inside a joined write. Every message in it is uncertain. A call canceled
// during the write keeps its payload charge to the end of that write. The large
// message that could not join was never started.
func TestJoinedWriteFailureIsUnknownForEveryStartedMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stallSession(t, Config{})
		released := make(chan struct{})
		lease := payload.New(func() { close(released) })
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		call := make(chan error, 1)
		go func() {
			_, err := s.Call(lease.Context(ctx), message.Message{Type: ceph.MonCommandMessage, Front: []byte("call")})
			lease.Release()
			call <- err
		}()
		synctest.Wait()
		if len(s.queue) == 0 {
			t.Fatal("missing queued delivery", len(s.queue))
		}
		joined := []*request{s.deliver(t, context.Background(), []byte("a")), s.deliver(t, context.Background(), []byte("b"))}
		large := make(chan error, 1)
		go func() {
			large <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Data: make([]byte, 64<<10)})
		}()
		synctest.Wait()
		if len(s.queue) < 4 {
			t.Fatal("missing queued delivery", len(s.queue))
		}
		s.releaseFirst(t)
		if _, err := io.ReadFull(s.peer, make([]byte, 8)); err != nil {
			t.Fatal(err)
		}
		cancel()
		var unknown *OutcomeUnknownError
		if err := peertest.Receive(t, call); !errors.As(err, &unknown) || !errors.Is(err, context.Canceled) {
			t.Fatal("started call", err)
		}
		select {
		case <-released:
			t.Fatal("the charge ended during the write")
		default:
		}
		_ = s.peer.Close()
		for _, r := range joined {
			if err := peertest.Receive(t, r.delivered); !errors.As(err, &unknown) || errors.Is(err, ErrNotSent) {
				t.Fatal("started message", err)
			}
		}
		if err := peertest.Receive(t, large); !errors.Is(err, ErrNotSent) || errors.As(err, &unknown) {
			t.Fatal("message that never started", err)
		}
		select {
		case <-released:
		case <-time.After(5 * time.Second):
			t.Fatal("payload charge survived the failed write")
		}
	})
}

// TestJoinedWriteKeepsItsDeadline leaves a joined write unread.
func TestJoinedWriteKeepsItsDeadline(t *testing.T) {
	s := stallSession(t, Config{WriteTimeout: time.Second})
	joined := []*request{s.deliver(t, context.Background(), []byte("a")), s.deliver(t, context.Background(), []byte("b"))}
	s.releaseFirst(t)
	var unknown *OutcomeUnknownError
	for _, r := range joined {
		if err := peertest.Receive(t, r.delivered); !errors.As(err, &unknown) || !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal("stalled write", err)
		}
	}
	s.Wait()
}

// TestRefusedMessageDoesNotStrandHeldFrames queues a message the session must
// refuse behind small ones. The refusal ends the session after the frames
// accepted before it were written.
func TestRefusedMessageDoesNotStrandHeldFrames(t *testing.T) {
	resume := func(context.Context, ResumeState) (*Transport, error) { return nil, ErrSessionReset }
	for name, c := range map[string]struct {
		config Config
		size   int
		limit  uint32
	}{
		"frame limit":    {size: 2000, limit: 1000},
		"unacknowledged": {config: Config{Resume: resume, MaxUnacked: 2}},
	} {
		t.Run(name, func(t *testing.T) {
			s := stallSession(t, c.config)
			if c.limit != 0 {
				// The writer reads its limit again only for the next message.
				s.mu.Lock()
				s.transport.writer.SetLimit(c.limit)
				s.mu.Unlock()
			}
			held := s.deliver(t, context.Background(), []byte("held"))
			refused := s.deliver(t, context.Background(), make([]byte, c.size))
			s.releaseFirst(t)
			if m := readRequest(t, s.reader); string(m.Front) != "held" {
				t.Fatal("held message", m)
			}
			if err := peertest.Receive(t, held.delivered); err != nil {
				t.Fatal("held message", err)
			}
			if err := peertest.Receive(t, refused.delivered); !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrLimitExceeded) {
				t.Fatal("refused message", err)
			}
			s.Wait()
		})
	}
}

// TestResumeAfterJoinedWriteFailure breaks a stateful connection inside a
// joined write. The next transport carries every message once, in order,
// including the one that was taken from the queue but could not start.
func TestResumeAfterJoinedWriteFailure(t *testing.T) {
	client, peer := net.Pipe()
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	t.Cleanup(func() { _ = peer.Close() })
	s := stallSession(t, Config{Resume: func(context.Context, ResumeState) (*Transport, error) {
		return &Transport{Conn: client, reader: transport.NewReader(client, 0), writer: transport.NewWriter(client, 0), PeerSequence: 1}, nil
	}})
	joined := []*request{s.deliver(t, context.Background(), []byte{2}), s.deliver(t, context.Background(), []byte{3})}
	large := s.deliver(t, context.Background(), append([]byte{4}, make([]byte, 64<<10)...))
	last := s.deliver(t, context.Background(), []byte{5})
	s.releaseFirst(t)
	if _, err := io.ReadFull(s.peer, make([]byte, 8)); err != nil {
		t.Fatal(err)
	}
	_ = s.peer.Close()
	reader := transport.NewReader(peer, 0)
	for sequence := uint64(2); sequence <= 5; sequence++ {
		if m := readRequest(t, reader); m.Sequence != sequence || m.Front[0] != byte(sequence) {
			t.Fatal("resumed stream", sequence, m.Sequence, m.Front[0])
		}
	}
	var unknown *OutcomeUnknownError
	for _, r := range joined {
		if err := peertest.Receive(t, r.delivered); !errors.As(err, &unknown) {
			t.Fatal("message in the failed write", err)
		}
	}
	if err := errors.Join(peertest.Receive(t, large.delivered), peertest.Receive(t, last.delivered)); err != nil || s.Err() != nil {
		t.Fatal("message after resumption", err, s.Err())
	}
}
