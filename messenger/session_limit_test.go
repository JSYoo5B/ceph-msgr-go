package messenger

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestWriteLimitsRejectOnlyUnstartedFrame(t *testing.T) {
	for _, bound := range []string{"frame", "unacked"} {
		for _, method := range []string{"Call", "Deliver"} {
			t.Run(bound+"/"+method, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				resume := func(context.Context, ResumeState) (*Transport, error) { return nil, ErrClosed }
				if bound == "frame" {
					resume = nil
				}
				s, peer := newResumableSession(t, resume, 1)
				_ = peer.c.SetDeadline(time.Now().Add(3 * time.Second))
				m := message.Message{Type: ceph.MonCommandMessage, Front: []byte("a"), Middle: []byte("b"), Data: []byte("c")}
				s.transport.writer.SetLimit(uint32(m.FrameSize()))
				s.Start()
				first := make(chan error, 1)
				go func() { _, err := s.Call(ctx, m); first <- err }()
				if got := readRequest(t, peer.r); got.Sequence != 1 {
					t.Fatal(got)
				}
				second := m
				if bound == "frame" {
					second.Data = []byte("cd")
				}
				var err error
				if method == "Call" {
					_, err = s.Call(ctx, second)
				} else {
					err = s.Deliver(ctx, second)
				}
				var unknown *OutcomeUnknownError
				if !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrLimitExceeded) || errors.As(err, &unknown) {
					t.Fatalf("rejected write: %v", err)
				}
				if err := <-first; !errors.As(err, &unknown) || !errors.Is(err, ErrLimitExceeded) || errors.Is(err, ErrNotSent) {
					t.Fatalf("started write: %v", err)
				}
				s.Wait()
				if !errors.Is(s.Err(), ErrLimitExceeded) || s.sent.Load() != 1 {
					t.Fatalf("cause %v, sent %d", s.Err(), s.sent.Load())
				}
			})
		}
	}
}
