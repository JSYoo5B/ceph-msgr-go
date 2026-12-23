package mds

import (
	"context"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
)

// openOnCancel orders the OPEN between WaitOpen selecting cancellation
// and beginSession inspecting the state. Only the test goroutine sends.
type openOnCancel struct {
	context.Context
	selected chan struct{}
	resumed  chan struct{}
}

func (c openOnCancel) Err() error {
	err := c.Context.Err()
	if err != nil {
		select {
		case c.selected <- struct{}{}:
		case <-c.resumed:
		}
		<-c.resumed
	}
	return err
}

func cancelOpening(ctx context.Context) (openOnCancel, context.CancelFunc) {
	wait, cancel := context.WithCancel(ctx)
	return openOnCancel{wait, make(chan struct{}), make(chan struct{})}, cancel
}

func (c openOnCancel) answer(t *testing.T, ctx context.Context, m *Connection, peer *mdsTestPeer) {
	t.Helper()
	defer close(c.resumed)
	select {
	case <-c.selected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	m.client.core.Mu.Lock()
	s := m.cephfs
	m.client.core.Mu.Unlock()
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
	if _, err := s.WaitOpen(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestOpenSessionCancellationRacingOpen(t *testing.T) {
	c, peers, ctx := cephfsTestClient(t)
	m, err := Open(ctx, c, Target{FilesystemID: 7, Address: "v2:192.0.2.1:6805/17"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	wait, cancel := cancelOpening(ctx)
	defer cancel()
	pending := mdsStartSession(m, wait, SessionOptions{RenewInterval: time.Hour})
	peer.next(t)
	cancel()
	wait.answer(t, ctx, m, peer)
	got := <-pending
	if got.err != nil || got.session == nil || got.session.Status().State != SessionOpen {
		t.Fatal("lost opened handle", got.err)
	}
}
