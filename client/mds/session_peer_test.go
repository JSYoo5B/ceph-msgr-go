package mds

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic MDS session peers check local protocol and lifetime policy. They
// are not native interoperability evidence.

func mdsSessionHead(op uint32, seq uint64) *wire.Encoder {
	e := &wire.Encoder{}
	e.U32(op)
	e.U64(seq)
	e.U64(0)
	e.U32(0)
	e.U32(0)
	return e
}

func mdsSessionReply(op uint32, seq uint64) message.Message {
	return message.Message{Type: ceph.ClientSessionMessage, Version: 1, CompatVersion: 1, Front: mdsSessionHead(op, seq).Data}
}

func mdsSessionV7(op uint32, seq uint64, metadata map[string]string, flags uint32, capAuths bool) message.Message {
	return sessionMessage(op, seq, metadata, flags, capAuths, clienttest.Profile(20))
}
func sessionMessage(op uint32, seq uint64, metadata map[string]string, flags uint32, capAuths bool, p clienttest.Release) message.Message {
	e := mdsSessionHead(op, seq)
	e.U32(uint32(len(metadata)))
	for k, v := range metadata {
		e.String(k)
		e.String(v)
	}
	features := []byte{}
	if op == cephmds.SessionOpen {
		features = binary.LittleEndian.AppendUint64(nil, p.CephFS)
	}
	e.Bytes(features)
	metric := wire.Encoder{}
	metric.Bytes(nil)
	e.Struct(1, 1, metric.Data)
	e.U32(flags)
	if p.Session >= 6 {
		if capAuths {
			e.U32(1)
			match := wire.Encoder{}
			match.U64(^uint64(0))
			match.U32(1)
			match.U32(1000)
			match.String("")
			match.String("cephfs")
			match.U8(0)
			auth := wire.Encoder{}
			auth.Struct(1, 1, match.Data)
			auth.U8(1)
			auth.U8(1)
			e.Struct(1, 1, auth.Data)
		} else {
			e.U32(0)
		}
	}
	if p.Session >= 7 {
		e.U64(^uint64(0))
	}
	return message.Message{Type: ceph.ClientSessionMessage, Version: p.Session, CompatVersion: 1, Front: e.Data}
}

func mdsSessionNext(t *testing.T, peer *mdsTestPeer, op uint32) cephmds.ClientSession {
	t.Helper()
	m := peer.next(t)
	if m.Type != ceph.ClientSessionMessage || m.Priority != 127 || m.CompatVersion != 1 || m.Transaction != 0 {
		t.Fatal("unexpected client session envelope", m.Type, m.Priority, m.CompatVersion, m.Transaction)
	}
	// Decode the client's request with the shared head layout.
	d := wire.NewDecoder(m.Front)
	got := cephmds.ClientSession{Version: m.Version, Op: d.U32(), Sequence: d.U64()}
	if got.Op != op {
		t.Fatalf("client session op = %d, want %d", got.Op, op)
	}
	return got
}

type mdsSessionOpenResult struct {
	session *Session
	err     error
}

func mdsStartSession(m *Connection, ctx context.Context, options SessionOptions) <-chan mdsSessionOpenResult {
	done := make(chan mdsSessionOpenResult, 1)
	go func() {
		s, err := m.OpenSession(ctx, options)
		done <- mdsSessionOpenResult{s, err}
	}()
	return done
}

func mdsOpenTestSession(t *testing.T, ctx context.Context, m *Connection, peer *mdsTestPeer, interval time.Duration) *Session {
	t.Helper()
	peer.sessions.Store(true)
	pending := mdsStartSession(m, ctx, SessionOptions{Metadata: map[string]string{"entity_id": "test"}, RenewInterval: interval})
	request := peer.next(t)
	if request.Type != ceph.ClientSessionMessage || request.Version != 7 {
		t.Fatal("REQUEST_OPEN envelope", request.Type, request.Version)
	}
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, map[string]string{}, 0, true))
	got := awaitSessionOpen(t, ctx, pending)
	if got.err != nil {
		t.Fatal(got.err)
	}
	renew := mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	if renew.Sequence != 1 || renew.Version != 1 {
		t.Fatal("OPEN did not trigger the immediate first renewal", renew)
	}
	peer.send(t, mdsSessionReply(cephmds.SessionRenewCaps, 1))
	return got.session
}

func mdsWaitState(t *testing.T, s *Session, state SessionState) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for s.Status().State != state {
		if time.Now().After(deadline) {
			t.Fatalf("session state = %d, want %d", s.Status().State, state)
		}
		time.Sleep(time.Millisecond)
	}
}

func awaitSessionOpen(t *testing.T, ctx context.Context, pending <-chan mdsSessionOpenResult) mdsSessionOpenResult {
	t.Helper()
	select {
	case result := <-pending:
		return result
	case <-ctx.Done():
		t.Fatal("waiting for MDS session open", ctx.Err())
		return mdsSessionOpenResult{}
	}
}
