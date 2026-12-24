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

func TestMetadataAdmissionCause(t *testing.T) {
	for _, path := range []string{"submit", "forward"} {
		for _, wait := range []string{"bytes", "slot"} {
			for _, end := range []string{"lost", "cancel"} {
				t.Run(path+"/"+wait+"/"+end, func(t *testing.T) {
					checkMetadataAdmissionCause(t, path, wait, end)
				})
			}
		}
	}
}

func checkMetadataAdmissionCause(t *testing.T, path, wait, end string) {
	t.Helper()
	c, s := mdsAdmissionSession(t)
	c.core.Config.MaxInFlightBytes = 4096
	base, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	var release func()
	if wait == "bytes" {
		held, err := c.core.Reserve(base, nil, 4096)
		if err != nil {
			t.Fatal(err)
		}
		release = held.Release
	} else {
		c.core.Calls <- struct{}{}
		release = c.core.ReleaseCall
	}
	request := Request{Op: cephmds.OpSetxattr, Data: make([]byte, 4096)}
	previous := &Session{conn: &Connection{client: c}}
	forward := &RequestCall{session: previous, transaction: 7, request: request, resolved: true, err: &RequestForwardedError{}}
	op, cancel := context.WithCancel(base)
	defer cancel()
	ctx := mdsAdmissionObserve(op)
	done := make(chan error, 1)
	go func() {
		if path == "forward" {
			_, err := s.ResubmitForwarded(ctx, forward)
			done <- err
			return
		}
		_, err := s.Submit(ctx, request)
		done <- err
	}()
	mdsAdmissionAwait(t, ctx.entered)
	want := errors.New("metadata session lost")
	if end == "lost" {
		s.lost(want)
	} else {
		want = context.Canceled
		cancel()
	}
	if err := <-done; !errors.Is(err, want) {
		t.Fatalf("admission returned %v, want %v", err, want)
	}
	if forward.forwarded || len(s.requests) != 0 {
		t.Fatal("failed admission consumed a forward or registered a request")
	}
	if wait == "slot" && len(c.core.Calls) != 1 {
		t.Fatal("lost another request's slot")
	}
	release()
	l, err := c.core.Reserve(base, nil, 4096)
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	if len(c.core.Calls) != 0 {
		t.Fatal("failed admission leaked a slot")
	}
}
