package osd

import (
	"errors"
	"testing"
)

func TestCloseJoinsConcurrentFailure(t *testing.T) {
	a := newClusterPair(t).serverCluster
	done := make(chan struct{})
	go func() { defer close(done); a.daemon.core.Fail(errors.New("daemon failure")) }()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	<-done
}
