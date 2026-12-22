package daemoncore

import (
	"errors"
	"net"
	"sync"
	"syscall"
	"testing"
)

type scriptedListener struct {
	net.Listener
	steps []error
	calls int
}

func (s *scriptedListener) Accept() (net.Conn, error) {
	s.calls++
	if len(s.steps) == 0 {
		return nil, errors.New("unexpected extra accept")
	}
	err := s.steps[0]
	s.steps = s.steps[1:]
	if err != nil {
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: err}
	}
	c, p := net.Pipe()
	_ = p.Close()
	return c, nil
}

func TestServeRetriesDescriptorExhaustionAndClosesOnFailure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		steps    []error
		accepted int
	}{
		{"permanent", []error{syscall.EINVAL}, 0},
		{"exhausted", []error{syscall.EMFILE, syscall.ENFILE, syscall.EMFILE, syscall.ENFILE, syscall.EMFILE}, 0},
		{"reset after success", []error{syscall.EMFILE, syscall.ENFILE, syscall.EMFILE, syscall.ENFILE, nil, syscall.ENFILE, nil, syscall.EINVAL}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = bound.Close() }()
			l := &scriptedListener{Listener: bound, steps: tc.steps}
			var a AdmissionLog
			var mu sync.Mutex
			var wg sync.WaitGroup
			var closed bool
			var failure, notified error
			var canceled, notifications, accepted int
			wg.Add(1)
			a.Serve(Loop{Listener: l, Max: 2, Mu: &mu, Workers: &wg, Closed: &closed, Failure: &failure, Signal: func() {},
				Cancel: func() { canceled++ }, OnFailure: func(err error) { notifications++; notified = err },
				Handshake: func(c net.Conn) {
					defer wg.Done()
					_ = c.Close()
					mu.Lock()
					accepted++
					a.Finish()
					mu.Unlock()
				},
			})
			wg.Wait()
			if l.calls != len(tc.steps) || accepted != tc.accepted || canceled != 1 || notifications != 1 || !errors.Is(failure, tc.steps[len(tc.steps)-1]) || notified != failure || a.Failed+a.Refused != 0 {
				t.Fatalf("calls=%d accepted=%d canceled=%d notifications=%d failure=%v notified=%v log=%+v", l.calls, accepted, canceled, notifications, failure, notified, a)
			}
			if err := bound.Close(); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("listener still open after terminal failure: %v", err)
			}
		})
	}
}
