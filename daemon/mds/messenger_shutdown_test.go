package mds

import (
	"errors"
	"testing"
)

func TestCloseJoinsConcurrentFailure(t *testing.T) {
	a := newMDSPair(t, nil).a.messenger
	done := make(chan struct{})
	go func() { defer close(done); a.daemon.core.Fail(errors.New("daemon failure")) }()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	<-done
}
