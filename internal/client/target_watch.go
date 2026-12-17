package client

import (
	"context"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type TargetWatch struct {
	Core             *Core
	Context          context.Context
	Cancel           context.CancelFunc
	Done             chan struct{}
	Source, Observed **messenger.Session
	Terminal         *error
	Start            uint64
	Next             func() uint64
	Active           func() bool
	StopLocked       func(error) bool
	Bind             func(*messenger.Session) error
	Subscribe        func(uint64) message.Message
}

func (s *TargetWatch) Stop(err error) {
	c := s.Core
	c.Mu.Lock()
	source := *s.Observed
	c.Mu.Unlock()
	if source != nil {
		if previous := source.Err(); FatalSessionError(previous) {
			s.FailCurrent(source, previous)
		}
	}
	c.Mu.Lock()
	s.StopLocked(err)
	c.Mu.Unlock()
	s.Cancel()
}
func (s *TargetWatch) FailCurrent(source *messenger.Session, err error) bool {
	c := s.Core
	c.Mu.Lock()
	current := *s.Terminal == nil && s.Active() && c.Mon == source && *s.Observed == source && !c.Closed && c.AuthErr == nil
	if current {
		s.StopLocked(err)
	}
	c.Mu.Unlock()
	if current {
		s.Cancel()
	}
	return current
}
func (s *TargetWatch) Run() {
	defer s.Core.WG.Done()
	defer close(s.Done)
	for {
		if err := s.Context.Err(); err != nil {
			s.Stop(err)
			return
		}
		c := s.Core
		c.Mu.Lock()
		terminal, closed, authErr := *s.Terminal, c.Closed, c.AuthErr
		mon, ready, changed := c.Mon, c.MonReady, c.Changed
		previous := *s.Observed
		if mon != previous || !ready {
			*s.Source = nil
		}
		c.Mu.Unlock()
		if terminal != nil {
			return
		}
		if closed {
			s.Stop(messenger.ErrClosed)
			return
		}
		if authErr != nil {
			s.Stop(authErr)
			return
		}
		if previous != nil && previous == mon && FatalSessionError(previous.Err()) {
			if s.FailCurrent(previous, previous.Err()) {
				return
			}
			continue
		}
		if mon != nil && ready && mon.Err() == nil {
			c.Mu.Lock()
			register := *s.Terminal == nil && s.Active() && c.Mon == mon && c.MonReady && !c.Closed && c.AuthErr == nil && *s.Source != mon
			next := s.Start
			var localErr error
			if register {
				next = s.Next()
				if s.Bind != nil {
					localErr = s.Bind(mon)
				}
				if localErr == nil {

					*s.Source, *s.Observed = mon, mon
				} else {
					s.StopLocked(localErr)
				}
			}
			c.Mu.Unlock()
			if localErr != nil {
				s.Cancel()
				return
			}
			if register {
				message := s.Subscribe(next)
				if err := mon.Send(s.Context, message); err != nil {
					if watchErr := s.Context.Err(); watchErr != nil {
						s.Stop(watchErr)
						return
					}
					if FatalSessionError(err) {
						if s.FailCurrent(mon, err) {
							return
						}
						continue
					}
					c.WakeMonitor()
				}
			}
		}
		var monDone <-chan struct{}
		if mon != nil {
			monDone = mon.Done()
		}
		select {
		case <-changed:
		case <-monDone:
			if (ready || previous == mon) && FatalSessionError(mon.Err()) {
				if s.FailCurrent(mon, mon.Err()) {
					return
				}
			}
			select {
			case <-changed:
			case <-s.Context.Done():
			case <-c.Ctx.Done():
			}
		case <-s.Context.Done():
		case <-c.Ctx.Done():
		}
	}
}
