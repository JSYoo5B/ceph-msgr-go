package messenger

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic stateful-resume checks: frame fields follow pinned
// msg/async/frames_v2.h ReconnectFrame and ProtocolV2 handle_reconnect. They
// are not native interoperability evidence. The WAIT answer is the frame
// native Ceph v20.2.4 assembles (nativeWaitFrame).

type reconnectFields struct {
	addresses                                []ceph.Address
	client, server, global, connect, message uint64
}

func decodeReconnect(f transport.Frame) (reconnectFields, error) {
	if f.Tag != transport.SessionReconnect || len(f.Segments) != 1 {
		return reconnectFields{}, errors.New("expected SESSION_RECONNECT")
	}
	d := wire.NewDecoder(f.Segments[0])
	r := reconnectFields{addresses: codec.DecodeAddresses(d), client: d.U64(), server: d.U64(), global: d.U64(), connect: d.U64(), message: d.U64()}
	return r, d.Done()
}

func TestResumeScriptObservesUnexpectedClientIdent(t *testing.T) {
	auth, fixture, err := freshMDSAuthorizer(cephx.AES256K, SecureMode)
	if err != nil {
		t.Fatal(err)
	}
	client, peer := net.Pipe()
	t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
	cfg := freshMDSPeerDefaults()
	unexpected := errors.New("resume script received CLIENT_IDENT")
	cfg.Reconnect = func(f transport.Frame, _ *transport.Reader, _ *transport.Writer) error {
		if f.Tag != transport.ClientIdent {
			return errors.New("expected the deliberately fresh identification")
		}
		return unexpected
	}
	done := make(chan error, 1)
	go func() { done <- freshMDSPeer(peer, fixture, SecureMode, cfg) }()
	tr, err := testFreshMDS(t.Context(), client, ceph.Address{Type: 2}, 0, auth, SecureMode, 4096, time.Second, nil)
	_ = client.Close()
	if peerErr := <-done; !errors.Is(peerErr, unexpected) || tr != nil || err == nil {
		t.Fatalf("fresh identification bypassed resume hook: peer %v, dial %v, admitted %t", peerErr, err, tr != nil)
	}
}

func TestResumeHandshakeFollowsRetriesAndReset(t *testing.T) {
	state := ResumeState{Addresses: []ceph.Address{{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:0")}}, ClientCookie: 5, ServerCookie: 17, GlobalSeq: 100, ConnectSeq: 0, InSeq: 9, Features: testFeatures, peerSupported: ^uint64(0), GlobalID: 42}
	nativeWait := messengertest.NativeWaitFrame(t)
	for name, tc := range map[string]struct {
		answers []func(reconnectFields) (transport.Tag, []byte)
		check   func(*testing.T, []reconnectFields)
		err     error
		peer    uint64
	}{
		"ok after retries": {answers: []func(reconnectFields) (transport.Tag, []byte){
			func(reconnectFields) (transport.Tag, []byte) {
				e := wire.Encoder{}
				e.U64(5)
				return transport.SessionRetry, e.Data
			},
			func(reconnectFields) (transport.Tag, []byte) {
				e := wire.Encoder{}
				e.U64(500)
				return transport.SessionRetryGlobal, e.Data
			},
			func(reconnectFields) (transport.Tag, []byte) {
				e := wire.Encoder{}
				e.U64(3)
				return transport.SessionReconnectOK, e.Data
			},
		}, peer: 3, check: func(t *testing.T, got []reconnectFields) {
			if len(got) != 3 || !reflect.DeepEqual(got[0].addresses, state.Addresses) || got[0].client != 5 || got[0].server != 17 || got[0].global != 101 || got[0].connect != 1 || got[0].message != 9 {
				t.Fatal("first reconnect fields", got)
			}
			if got[1].connect != 6 || got[1].global != 101 || got[2].global != 501 || got[2].connect != 6 {
				t.Fatal("retry sequences", got)
			}
		}},
		"reset": {answers: []func(reconnectFields) (transport.Tag, []byte){
			func(reconnectFields) (transport.Tag, []byte) { return transport.SessionReset, []byte{1} },
		}, err: ErrSessionReset},
		"partial reset": {answers: []func(reconnectFields) (transport.Tag, []byte){
			func(reconnectFields) (transport.Tag, []byte) { return transport.SessionReset, []byte{0} },
		}, err: ErrSessionReset},
		"wait": {answers: []func(reconnectFields) (transport.Tag, []byte){
			func(reconnectFields) (transport.Tag, []byte) { return nativeWait.Tag, nativeWait.Segments[0] },
		}, err: message.ErrFrame},
	} {
		t.Run(name, func(t *testing.T) {
			state := state
			state.instance = testInstance(77, 100)
			auth, fixture, err := freshMDSAuthorizer(cephx.AES256K, SecureMode)
			if err != nil {
				t.Fatal(err)
			}
			client, peer := net.Pipe()
			t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
			cfg := freshMDSPeerDefaults()
			var seen []reconnectFields
			cfg.Reconnect = func(f transport.Frame, r *transport.Reader, w *transport.Writer) error {
				for i, answer := range tc.answers {
					if i > 0 {
						var err error
						if f, err = r.Read(); err != nil {
							return err
						}
					}
					got, err := decodeReconnect(f)
					if err != nil {
						return err
					}
					seen = append(seen, got)
					tag, payload := answer(got)
					if err := w.Write(transport.Frame{Tag: tag, Segments: [][]byte{payload}}); err != nil {
						return err
					}
				}
				// Like a real server, keep the stream open until the client
				// finishes admission and closes it.
				_, _ = r.Read()
				return nil
			}
			done := make(chan error, 1)
			go func() { done <- freshMDSPeer(peer, fixture, SecureMode, cfg) }()
			tr, err := testResume(context.Background(), client, ceph.Address{Type: 2}, auth, SecureMode, 4096, time.Second, state)
			if tc.err != nil {
				if !errors.Is(err, tc.err) {
					t.Fatal("resume error", err)
				}
				_ = client.Close()
				if err := <-done; err != nil {
					t.Fatal("resume peer", err)
				}
				if len(seen) != len(tc.answers) {
					t.Fatalf("observed %d reconnects, want %d", len(seen), len(tc.answers))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			_ = client.Close()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			tc.check(t, seen)
			if tr.PeerSequence != tc.peer || tr.Resume.ConnectSeq != 6 || tr.Resume.GlobalSeq != 501 || tr.GlobalID != 42 || tr.Features != testFeatures || tr.PeerSupported() != ^uint64(0) {
				t.Fatal("resumed transport", tr.PeerSequence, tr.Resume)
			}
			// The peer's RETRY_GLOBAL moved the client instance, not only
			// this session: its next identification exceeds the peer's value.
			if next, err := state.instance.nextGlobalSeq(0); err != nil || next != 502 {
				t.Fatal("instance global sequence after RETRY_GLOBAL", next, err)
			}
		})
	}
	if _, err := testResume(context.Background(), &net.TCPConn{}, ceph.Address{}, nil, SecureMode, 4096, time.Second, ResumeState{}); err == nil || err.Error() != "ceph messenger: incomplete stateful resume state" {
		t.Fatal("expected incomplete resume state refusal", err)
	}
	// A state without the identifying instance could not advance its
	// sequence, so it is refused before any frame.
	client, server := net.Pipe()
	defer cleanuptest.Close(server)
	if _, err := testResume(context.Background(), client, ceph.Address{Type: 2}, nil, SecureMode, 4096, time.Second, state); err == nil || err.Error() != "ceph messenger: incomplete stateful resume state" {
		t.Fatal("expected incomplete resume state refusal", err)
	}
}

type resumablePeer struct {
	r *transport.Reader
	w *transport.Writer
	c net.Conn
}

func newResumableSession(t *testing.T, resume func(context.Context, ResumeState) (*Transport, error), maxUnacked int) (*Session, resumablePeer) {
	t.Helper()
	client, peer := net.Pipe()
	state := ResumeState{Addresses: []ceph.Address{{Type: 2, Nonce: 1}}, ClientCookie: 1, ServerCookie: 2, GlobalSeq: 3, GlobalID: 42}
	s := New(&Transport{Conn: client, reader: transport.NewReader(client, 0), writer: transport.NewWriter(client, 0), Resume: state}, Config{Replies: testReplies, WriteTimeout: time.Second, Resume: resume, ResumeTimeout: 2 * time.Second, MaxUnacked: maxUnacked})
	t.Cleanup(func() { s.Fail(ErrClosed); _ = peer.Close(); s.Wait() })
	return s, resumablePeer{r: transport.NewReader(peer, 0), w: transport.NewWriter(peer, 0), c: peer}
}

func TestStatefulSessionResumesAndRetransmitsUnacknowledged(t *testing.T) {
	next := make(chan resumablePeer, 1)
	var states []ResumeState
	resume := func(ctx context.Context, state ResumeState) (*Transport, error) {
		states = append(states, state)
		client, peer := net.Pipe()
		next <- resumablePeer{r: transport.NewReader(peer, 0), w: transport.NewWriter(peer, 0), c: peer}
		resumed := state
		resumed.ConnectSeq++
		return &Transport{Conn: client, reader: transport.NewReader(client, 0), writer: transport.NewWriter(client, 0), Resume: resumed, PeerSequence: 1}, nil
	}
	s, first := newResumableSession(t, resume, 0)
	s.Start()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		reply, err := s.Call(ctx, message.Message{Type: ceph.MonCommandMessage, Front: []byte{1}})
		if err == nil && reply.Front[0] != 9 {
			err = errors.New("wrong reply")
		}
		result <- err
	}()
	call := readRequest(t, first.r)
	if err := s.Send(ctx, message.Message{Type: 22, Front: []byte{2}}); err != nil {
		t.Fatal(err)
	}
	send := readRequest(t, first.r)
	if call.Sequence != 1 || send.Sequence != 2 {
		t.Fatal("initial sequences", call.Sequence, send.Sequence)
	}
	s.mu.Lock()
	backing := s.unacked
	s.mu.Unlock()
	// The peer delivers one message to the client, then the TCP stream dies.
	if err := first.w.Write(transport.MessageFrame(message.Message{Sequence: 1, Type: 22, Front: []byte{7}})); err != nil {
		t.Fatal(err)
	}
	ack, err := first.r.Read()
	if err != nil || ack.Tag != transport.Ack || len(ack.Segments) != 1 || len(ack.Segments[0]) != 8 || binary.LittleEndian.Uint64(ack.Segments[0]) != 1 {
		t.Fatalf("delivery ACK: %v, %v", ack, err)
	}
	_ = first.c.Close()
	second := <-next
	// PeerSequence 1: the call frame arrived; the Send frame is retransmitted
	// with its original sequence before anything new.
	resent := readRequest(t, second.r)
	s.mu.Lock()
	cleared := reflect.DeepEqual(backing[0], message.Message{})
	s.mu.Unlock()
	if !cleared {
		t.Fatal("resume kept the acknowledged payload")
	}
	if resent.Sequence != 2 || resent.Front[0] != 2 || resent.AckSequence != 1 {
		t.Fatal("retransmission", resent)
	}
	if len(states) != 1 || states[0].InSeq != 1 || states[0].ClientCookie != 1 {
		t.Fatal("resume state", states)
	}
	// A duplicate of an already received message is dropped; the reply
	// continues the gapless stream.
	if err := second.w.Write(transport.MessageFrame(message.Message{Sequence: 1, Type: 22, Front: []byte{7}})); err != nil {
		t.Fatal(err)
	}
	if err := second.w.Write(transport.MessageFrame(message.Message{Sequence: 2, Type: ceph.MonCommandReplyMessage, Transaction: call.Transaction, Front: []byte{9}})); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal("call did not survive the resume", err)
	}
	if err := s.Send(ctx, message.Message{Type: 22, Front: []byte{3}}); err != nil {
		t.Fatal(err)
	}
	if m := readRequest(t, second.r); m.Sequence != 3 {
		t.Fatal("post-resume sequence", m.Sequence)
	}
	if s.Resumes() != 1 || s.Err() != nil {
		t.Fatal("resume accounting", s.Resumes(), s.Err())
	}
	// A sequence gap is terminal for a stateful stream.
	if err := second.w.Write(transport.MessageFrame(message.Message{Sequence: 4, Type: 22})); err != nil {
		t.Fatal(err)
	}
	<-s.Done()
	if !errors.Is(s.Err(), message.ErrFrame) {
		t.Fatal("gap accepted", s.Err())
	}
}

func TestStatefulSessionTerminalResumeOutcomes(t *testing.T) {
	t.Run("reset", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var attempts atomic.Int32
			reset := func(ctx context.Context, state ResumeState) (*Transport, error) {
				attempts.Add(1)
				return nil, ErrSessionReset
			}
			s, peer := newResumableSession(t, reset, 0)
			s.Start()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			result := make(chan error, 1)
			go func() {
				_, err := s.Call(ctx, message.Message{Type: ceph.MonCommandMessage})
				result <- err
			}()
			readRequest(t, peer.r)
			_ = peer.c.Close()
			var unknown *OutcomeUnknownError
			if err := <-result; !errors.As(err, &unknown) || !errors.Is(err, ErrSessionReset) {
				t.Fatal("reset must end the session with an unknown outcome", err)
			}
			if attempts.Load() != 1 {
				t.Fatal("reset retried", attempts.Load())
			}
		})
	})
	t.Run("retry deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Transient dial failures retry until the episode deadline.
			var dials atomic.Int32
			refused := func(ctx context.Context, state ResumeState) (*Transport, error) {
				dials.Add(1)
				return nil, errors.New("connection refused")
			}
			s, peer := newResumableSession(t, refused, 0)
			s.config.ResumeTimeout = 300 * time.Millisecond
			s.Start()
			_ = peer.c.Close()
			<-s.Done()
			if dials.Load() < 2 || !errors.Is(s.Err(), context.DeadlineExceeded) {
				t.Fatal("bounded retries", dials.Load(), s.Err())
			}
		})
	})
	t.Run("malformed acknowledgement", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Protocol errors never resume.
			called := atomic.Bool{}
			never := func(ctx context.Context, state ResumeState) (*Transport, error) {
				called.Store(true)
				return nil, errors.New("unexpected")
			}
			s, peer := newResumableSession(t, never, 0)
			s.Start()
			if err := peer.w.Write(transport.Frame{Tag: transport.Ack, Segments: [][]byte{{1}}}); err != nil {
				t.Fatal(err)
			}
			<-s.Done()
			if called.Load() || !errors.Is(s.Err(), message.ErrFrame) {
				t.Fatal("protocol error resumed", s.Err())
			}
		})
	})
	t.Run("retained limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// The retained-message bound is enforced.
			s, peer := newResumableSession(t, func(context.Context, ResumeState) (*Transport, error) {
				t.Error("unexpected resume")
				return nil, ErrClosed
			}, 1)
			s.Start()
			if err := s.Send(t.Context(), message.Message{Type: ceph.ClientSessionMessage}); err != nil {
				t.Fatal(err)
			}
			readRequest(t, peer.r)
			if err := s.Send(t.Context(), message.Message{Type: ceph.ClientSessionMessage}); err != nil {
				t.Fatal(err)
			}
			<-s.Done()
			if !errors.Is(s.Err(), wire.ErrLimit) {
				t.Fatal("unacknowledged bound", s.Err())
			}
		})
	})
	t.Run("close during resume", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Close during a pending resume ends it.
			block := make(chan struct{})
			slow := func(ctx context.Context, state ResumeState) (*Transport, error) {
				close(block)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			s, peer := newResumableSession(t, slow, 0)
			s.Start()
			_ = peer.c.Close()
			<-block
			s.Fail(ErrClosed)
			s.Wait()
			if !errors.Is(s.Err(), ErrClosed) {
				t.Fatal(s.Err())
			}

		})
	})
}
