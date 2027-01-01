package osd

import (
	"errors"
	"net"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestOSDClusterListenerFailureCancelsHandshake(t *testing.T) {
	l := newClusterPair(t).serverCluster
	daemontest.CheckListenerFailure(t, l.State().Bound.String(), l.options.Listener, func() (int, error) {
		s := l.State()
		return s.Handshakes, s.Err
	})
	if _, err := l.Accept(daemontest.Bounded(t)); !errors.Is(err, l.State().Err) {
		t.Fatal("listener cause", err)
	}
}

func TestClusterWaitRefusalTerminal(t *testing.T) {
	c := newClusterPair(t).serverCluster
	ctx := daemontest.Bounded(t)
	conn, err := net.Dial("tcp", c.State().Bound.String())
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	got, err := c.WaitRefusal(ctx, 0)
	if err != nil || got.Sequence == 0 || got.Err == nil {
		t.Fatal(got, err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WaitRefusal(ctx, got.Sequence); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal(err)
	}
}
