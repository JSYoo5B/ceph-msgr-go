package mon

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// MgrClose identifies the service and daemon named by an MMgrClose.
type MgrClose struct{ ServiceName, DaemonName string }

func (s *MgrSession) decodeManager(m message.Message) (any, error) {
	switch m.Type {
	case ceph.MgrConfigureMessage:
		c, err := mgr.DecodeMgrConfigure(m, s.maxFrame)
		if err != nil {
			return nil, err
		}
		return mgrservice.Configure{StatsPeriod: time.Duration(c.StatsPeriod) * time.Second, StatsThreshold: c.StatsThreshold, Extension: c.Extension}, nil
	case ceph.MgrCloseMessage:
		service, name, err := mgr.DecodeMgrClose(m, s.maxFrame)
		if err != nil {
			return nil, err
		}
		return MgrClose{service, name}, nil
	default:
		return nil, ErrMessageType
	}
}

// MgrOpen supplies the MON identity and native configuration for MMgrOpen.
// DaemonName is the MON name. ServiceName is empty or "mon".
// SendOpen copies both blobs during encoding and retains neither slice.
type MgrOpen struct {
	DaemonName, ServiceName string
	Config, ConfigDefaults  []byte
}

// SendOpen writes a non-service daemon open with the MON name and native
// config blobs. A stock MON uses an empty service or "mon" when supplying
// metadata. A configure may precede refusal if the MGR lacks daemon state.
func (s *MgrSession) SendOpen(ctx context.Context, open MgrOpen) error {
	release, err := admitStatelessSend(ctx, s.sends, s.session)
	if err != nil {
		return err
	}
	defer release()
	m, err := mgr.EncodeMgrDaemonOpen(open.DaemonName, open.ServiceName, open.Config, open.ConfigDefaults, s.maxFrame)
	if err != nil {
		return daemon.NotSent(err)
	}
	return s.send(ctx, m)
}

// SendUpdate writes replacement metadata for mon.name. Empty metadata is
// refused before transmission. The caller decides when an update is due.
func (s *MgrSession) SendUpdate(ctx context.Context, name string, metadata map[string]string) error {
	release, err := admitStatelessSend(ctx, s.sends, s.session)
	if err != nil {
		return err
	}
	defer release()
	m, err := mgr.MgrUpdate("mon", name, metadata)
	if err != nil {
		return daemon.NotSent(err)
	}
	return s.send(ctx, m)
}

// SendReport writes caller-supplied counters and health metrics. Packed
// must encode the declared counters in path order. A schema refusal wraps
// ceph.ErrDaemonClientContent. Completed and uncertain writes advance the
// session schema. The caller schedules reports from the configure period.
func (s *MgrSession) SendReport(ctx context.Context, r cephmgr.MgrDaemonReport) error {
	release, err := admitStatelessSend(ctx, s.sends, s.session)
	if err != nil {
		return err
	}
	defer release()
	err = s.reports.Send(ctx, r, s.maxFrame, s.send)
	var unknown *messenger.OutcomeUnknownError
	if errors.Is(err, messenger.ErrLimitExceeded) && !errors.As(err, &unknown) && !errors.Is(err, messenger.ErrNotSent) {
		return daemon.NotSent(err)
	}
	return err
}

func (s *MgrSession) routeReply(m message.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ch := s.pending[m.Transaction]; ch != nil {
		ch <- m
		delete(s.pending, m.Transaction)
	}
}

// Command proxies raw words and bulk input to the MGR under the MON's
// authority. The caller checks authorization and proxy limits. The result
// owns its output and retains negative server codes alongside *ceph.CommandError. A cancellation or
// loss after writing starts without a known reply returns a
// *messenger.OutcomeUnknownError. Commands are never replayed.
func (s *MgrSession) Command(ctx context.Context, words []string, input []byte) (ceph.Result, error) {
	release, err := admitStatelessSend(ctx, s.sends, s.session)
	if err != nil {
		return ceph.Result{}, err
	}
	m := command.MgrCommand(ceph.FSID{}, words, input)
	if err := frameFits(m, s.maxFrame); err != nil {
		release()
		return ceph.Result{}, err
	}
	m.Data = append([]byte(nil), input...)
	reply := make(chan message.Message, 1)
	s.mu.Lock()
	if s.pending == nil {
		s.pending = make(map[uint64]chan message.Message)
	}
	m.Transaction = s.nextTID
	s.nextTID++
	s.pending[m.Transaction] = reply
	s.mu.Unlock()

	err = s.session.Deliver(ctx, m)
	release()
	if err == nil {
		select {
		case r := <-reply:
			return s.commandResult(r)
		case <-ctx.Done():
			err = &messenger.OutcomeUnknownError{Cause: ctx.Err()}
		case <-s.Done():
			err = &messenger.OutcomeUnknownError{Cause: s.Err()}
		}
	}
	s.mu.Lock()
	delete(s.pending, m.Transaction)
	s.mu.Unlock()
	if !errors.Is(err, messenger.ErrNotSent) {
		select {
		case r := <-reply:
			return s.commandResult(r)
		default:
		}
	}
	return ceph.Result{}, err
}

func (s *MgrSession) commandResult(m message.Message) (ceph.Result, error) {
	result, err := command.CommandReply(m, s.maxFrame)
	if err != nil {
		return result, &messenger.OutcomeUnknownError{Cause: err}
	}
	if result.Code < 0 {
		return result, &ceph.CommandError{Code: result.Code, Message: result.Message}
	}
	return result, nil
}
