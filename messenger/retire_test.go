package messenger

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestRetirementRejectsLateAdmissionAndDrainsAcceptedRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, reader, writer := testSession(t)
		s.Start()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		accepted := make(chan error, 1)
		go func() {
			_, err := s.Call(ctx, message.Message{Type: ceph.MonCommandMessage})
			accepted <- err
		}()
		request := readRequest(t, reader)
		s.Retire()
		_, err := s.Call(ctx, message.Message{Type: ceph.MonCommandMessage})
		var unknown *OutcomeUnknownError
		if !errors.Is(err, ErrRetired) || errors.As(err, &unknown) {
			t.Fatal("late admission was not rejected before transmission", err)
		}
		idle := make(chan error, 1)
		go func() { idle <- s.WaitIdle(ctx) }()
		synctest.Wait()
		select {
		case err := <-idle:
			t.Fatal("retirement forgot an accepted request", err)
		default:
		}
		// One local wait can expire without retiring the pending request
		// or waking the other drain waiter.
		short, stop := context.WithTimeout(ctx, time.Millisecond)
		defer stop()
		if err := s.WaitIdle(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("drain deadline", err)
		}
		synctest.Wait()
		select {
		case err := <-idle:
			t.Fatal("another waiter canceled the drain", err)
		default:
		}
		reply(t, writer, request, 1)
		if err := <-accepted; err != nil {
			t.Fatal("retirement interrupted an accepted request", err)
		}
		if err := <-idle; err != nil {
			t.Fatal("retirement did not drain", err)
		}
		s.Fail(ErrRetired)
		_, err = s.Call(ctx, message.Message{Type: ceph.MonCommandMessage})
		if !errors.Is(err, ErrRetired) || errors.As(err, &unknown) {
			t.Fatal("retired session lost its admission rejection", err)
		}
	})
}
