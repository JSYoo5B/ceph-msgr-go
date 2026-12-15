package client

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"io"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func admissionTerminationSession(t *testing.T) *messenger.Session {
	t.Helper()
	conn, peer := net.Pipe()
	s := messenger.New(&messenger.Transport{Conn: conn}, messenger.Config{}, nil, nil)
	t.Cleanup(func() { s.Fail(messenger.ErrClosed); _ = peer.Close(); s.Wait() })
	return s
}

func TestMonitorAdmissionReadyDoesNotTerminateSession(t *testing.T) {
	s := admissionTerminationSession(t)
	ready := make(chan struct{})
	close(ready)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := WaitMonitorAdmission(ctx, s, ready); err != nil {
		t.Fatal("verified monitor did not finish admission", err)
	}
	select {
	case <-s.Done():
		t.Fatal("successful admission terminated its session", s.Err())
	default:
	}
}

func TestMonitorAdmissionPreservesProtocolFailureWhenContextAlsoEnds(t *testing.T) {
	for _, end := range []string{"canceled", "deadline"} {
		t.Run(end, func(t *testing.T) {
			s := admissionTerminationSession(t)
			protocol := fmt.Errorf("%w: invalid MGR map: %w", message.ErrFrame, io.ErrUnexpectedEOF)
			s.Fail(protocol)
			var ctx context.Context
			var cancel context.CancelFunc
			if end == "deadline" {
				ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			} else {
				ctx, cancel = context.WithCancel(context.Background())
				cancel()
			}
			defer cancel()
			ready := make(chan struct{})
			// Both terminal events are ready before admission resumes. The
			// result must retain the established cause whichever select wins.
			for i := 0; i < 64; i++ {
				if err := WaitMonitorAdmission(ctx, s, ready); err != protocol || !errors.Is(err, message.ErrFrame) || !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatal("admission replaced its established protocol failure", i, err)
				}
			}
		})
	}
}

func TestMonitorAdmissionContextTerminationPrecedesLaterProtocolFailure(t *testing.T) {
	s := admissionTerminationSession(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := WaitMonitorAdmission(ctx, s, make(chan struct{}))
	if !errors.Is(err, context.Canceled) {
		t.Fatal("admission did not return its canceled context", err)
	}
	// A reader may finish decoding just after cancellation wins admission.
	// It must not establish a different session cause in that interval.
	s.Fail(fmt.Errorf("%w: invalid MGR map: %w", message.ErrFrame, io.ErrUnexpectedEOF))
	if s.Err() != err || !errors.Is(s.Err(), context.Canceled) {
		t.Fatal("late protocol failure replaced admission cancellation", s.Err(), err)
	}
}
