package mds

import (
	"context"
	"errors"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestPayloadMetadataResolution(t *testing.T) {
	s, stop := payloadSession(8192)
	defer stop()
	core := s.conn.client.core
	core.Config.MaxInFlightBytes = 4096
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := Request{Op: cephmds.OpSetxattr, Data: make([]byte, 4097)}
	if _, err := s.Submit(ctx, req); !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal(err)
	}
	req.Data = req.Data[:4096]
	call, err := s.Submit(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	local, end := context.WithCancel(ctx)
	end()
	if _, err := call.WaitSafe(local); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// Detach the ordered writer first. The unsafe call still owns its charge.
	s.conn.session.Fail(messenger.ErrClosed)
	s.mu.Lock()
	call.first = &Reply{}
	if call.charge == nil {
		s.mu.Unlock()
		t.Fatal("wait released replay state")
	}
	call.safe = &Reply{Safe: true}
	s.resolveLocked(call, nil)
	s.resolveLocked(call, nil)
	s.mu.Unlock()
	l, err := core.Reserve(ctx, nil, 4096)
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
}
