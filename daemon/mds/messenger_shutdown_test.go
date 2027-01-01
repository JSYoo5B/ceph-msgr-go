package mds

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

func TestCloseJoinsConcurrentFailure(t *testing.T) {
	a := newMDSPair(t, nil).a.messenger
	cause := errors.New("daemon failure")
	done := make(chan struct{})
	go func() { defer close(done); a.daemon.core.Fail(cause) }()
	ctx := daemontest.Bounded(t)
	select {
	case <-a.ctx.Done():
	case <-ctx.Done():
		t.Fatal("failure did not start shutdown")
	}

	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("failure did not return")
	}
	if st := a.State(); !st.Closed || !errors.Is(st.Err, cause) || st.Handshakes != 0 {
		t.Fatal(st)
	}
	if a.daemon.messenger.Load() != nil {
		t.Fatal("closed messenger still published")
	}
}
