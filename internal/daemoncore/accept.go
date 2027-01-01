package daemoncore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// AcceptRefusal is the record of a handshake that ended with err.
func AcceptRefusal(remote netip.AddrPort, peer messenger.AcceptedPeer, err error) presence.ListenerRefusal {
	refusal := presence.ListenerRefusal{Time: time.Now(), Remote: remote, Reason: err.Error(), Err: err}
	var accept *messenger.AcceptError
	if errors.As(err, &accept) {
		refusal.Stage, refusal.Refused, refusal.Reason = string(accept.Stage), accept.Refused, accept.Err.Error()
	}
	if policy.PeerTicket(peer.Auth).EntityType != 0 {
		refusal.Entity = ceph.EntityName{Type: policy.PeerTicket(peer.Auth).EntityType, ID: policy.PeerTicket(peer.Auth).EntityID}.String()
	}
	return refusal
}

// AdmissionLog is protected by the owning listener's mutex. Handshake completion
// releases the slot under the same lock as publication.
type AdmissionLog struct {
	Handshakes      int
	Refused, Failed uint64
	Recent          []presence.ListenerRefusal
}

// Record appends a sequenced refusal or failure with the listener mutex held.
func (a *AdmissionLog) Record(r presence.ListenerRefusal) {
	if r.Refused {
		a.Refused++
	} else {
		a.Failed++
	}
	r.Sequence = a.Refused + a.Failed
	a.Recent = append(a.Recent, r)
	const maxRecentRefusals = 32
	if len(a.Recent) > maxRecentRefusals {
		a.Recent = slices.Delete(a.Recent, 0, 1)
	}
}

// Finish releases one handshake slot with the listener mutex held.
func (a *AdmissionLog) Finish() { a.Handshakes-- }

// Loop shares listener state with Serve. Mu guards Closed, Failure and
// the admission log. Signal runs under Mu. OnFailure runs without it.
// Handshake owns the connection and must call Finish under Mu and
// Workers.Done when its worker exits.
type Loop struct {
	Listener  net.Listener
	Max       int
	Mu        *sync.Mutex
	Workers   *sync.WaitGroup
	Closed    *bool
	Failure   *error
	Signal    func()
	Cancel    context.CancelFunc
	OnFailure func(error)
	Handshake func(net.Conn)
}

// Ceph v20.2.4 src/common/options/global.yaml.in and
// src/msg/async/AsyncMessenger.cc allow four consecutive descriptor
// failures before the next one is fatal. Pause between attempts so a
// depleted descriptor table does not exhaust the budget in a tight loop.
const descriptorRetries = 4

// Serve accepts connections until shutdown or a fatal listener error.
// The caller counts Serve in Workers. Serve counts each handshake before
// launching it and closes the listener on the first fatal accept error.
func (a *AdmissionLog) Serve(l Loop) {
	failures := 0
	defer l.Workers.Done()
	for {
		conn, err := l.Listener.Accept()
		l.Mu.Lock()
		if err != nil {
			recorded := !*l.Closed && *l.Failure == nil
			if recorded && failures < descriptorRetries && (errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE)) {
				failures++
				l.Mu.Unlock()
				time.Sleep(25 * time.Millisecond)
				continue
			}
			if recorded {
				*l.Failure = err
			}
			l.Signal()
			l.Mu.Unlock()
			if recorded {
				_ = l.Listener.Close()
			}
			l.Cancel()
			if recorded && l.OnFailure != nil {
				l.OnFailure(err)
			}
			return
		}
		failures = 0
		if *l.Closed {
			l.Mu.Unlock()
			_ = conn.Close()
			return
		}
		if a.Handshakes >= l.Max {
			a.Record(presence.ListenerRefusal{Time: time.Now(), Remote: connect.Endpoint(conn.RemoteAddr()), Stage: "admission", Refused: true, Reason: "too many concurrent handshakes"})
			l.Signal()
			l.Mu.Unlock()
			_ = conn.Close()
			continue
		}
		a.Handshakes++
		l.Workers.Add(1)
		l.Mu.Unlock()
		go l.Handshake(conn)
	}
}

// Wait returns the first retained refusal after the sequence, checking
// terminal under mu only when no such record is available.
func (a *AdmissionLog) Wait(ctx context.Context, after uint64, mu *sync.Mutex, terminal func() error, changed *chan struct{}) (presence.ListenerRefusal, error) {
	for {
		mu.Lock()
		for _, r := range a.Recent {
			if r.Sequence > after {
				mu.Unlock()
				return r, nil
			}
		}
		err, ch := terminal(), *changed
		mu.Unlock()
		if err != nil {
			return presence.ListenerRefusal{}, err
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return presence.ListenerRefusal{}, ctx.Err()
		}
	}
}

// Bounds fills a role's public options in place. Optional fields apply
// only to listeners with per-peer message queues.
type Bounds struct {
	Handshakes, Peers, Pending, Buffered, Queued *int
	Handshake, Interval, Timeout                 *time.Duration
	Frame                                        *uint32
	Bytes                                        *int
}

// Resolve applies defaults and validates the resulting listener bounds.
func (b Bounds) Resolve(defaults Options) error {
	if *b.Handshake == 0 {
		*b.Handshake = 10 * time.Second
	}
	if *b.Interval == 0 {
		*b.Interval = defaults.KeepaliveInterval
	}
	if *b.Timeout == 0 {
		*b.Timeout = defaults.KeepaliveTimeout
	}
	if *b.Frame == 0 {
		*b.Frame = defaults.MaxFrameSize
	}
	if *b.Handshake < 0 || *b.Interval <= 0 || *b.Timeout <= *b.Interval {
		return errors.New("ceph: invalid listener timeouts")
	}
	if *b.Frame < 1024 || *b.Frame > 1<<30 {
		return errors.New("ceph: frame limit must be between 1 KiB and 1 GiB")
	}
	if b.Bytes != nil {
		if *b.Bytes == 0 {
			*b.Bytes = int(*b.Frame)
		}
		if *b.Bytes < 1024 || *b.Bytes > 1<<30 {
			return errors.New("ceph: invalid MaxBufferedBytes")
		}
	}

	for _, f := range []struct {
		v        *int
		def, max int
		name     string
	}{
		{b.Handshakes, 16, 1024, "MaxHandshakes"}, {b.Peers, 256, 65536, "MaxPeers"}, {b.Buffered, 64, 4096, "MaxBufferedMessages"}, {b.Queued, 1024, 65536, "MaxQueuedMessages"},
	} {
		if f.v == nil {
			continue
		}
		if *f.v == 0 {
			*f.v = f.def
		}
		if *f.v < 1 || *f.v > f.max {
			return fmt.Errorf("ceph: %s must be between 1 and %d", f.name, f.max)
		}
	}
	if *b.Pending == 0 {
		*b.Pending = min(16, *b.Peers)
	}
	if *b.Pending < 1 || *b.Pending > *b.Peers {
		return errors.New("ceph: MaxPendingPeers must be between 1 and MaxPeers")
	}
	return nil
}

// PopPending returns the oldest entry of the queue *q, waiting under ctx;
// a canceled wait consumes nothing.
func PopPending[T any](ctx context.Context, mu *sync.Mutex, q *[]T, changed *chan struct{}, signal func(), terminal func() error) (T, error) {
	var zero T
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		done := ctx.Done()
		mu.Lock()
		if daemon.Signaled(done) {
			mu.Unlock()
			return zero, ctx.Err()
		}
		if len(*q) > 0 {
			v := (*q)[0]
			(*q)[0] = zero
			*q = (*q)[1:]
			signal()
			mu.Unlock()
			return v, nil
		}
		err, ch := terminal(), *changed
		mu.Unlock()
		if err != nil {
			return zero, err
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}
}
