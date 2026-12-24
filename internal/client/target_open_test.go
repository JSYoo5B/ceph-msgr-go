package client_test

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

const targetEndpoint = "192.0.2.1:6805"

// The first service dial holds an authorizer for the original MON identity.
// A replacement MON issues tickets for id, as do subsequent service peers.
type targetPeers struct {
	id               atomic.Uint64
	holdRecovery     atomic.Bool
	attempts         atomic.Int32
	started, release chan struct{}
	silent           net.Conn
	sent             chan message.Message
}

func dialTargetPeers(t *testing.T, ctx context.Context, role uint32) (*control.Client, *targetPeers) {
	t.Helper()
	p := &targetPeers{started: make(chan struct{}), release: make(chan struct{}), sent: make(chan message.Message, 1)}
	p.id.Store(42)
	opts := controltest.Options(t, 20, [16]byte{1})
	opts.EnableMDS, opts.EnableOSD = role == ceph.EntityTypeMDS, role == ceph.EntityTypeOSD
	// Let the endpoint timer fire before the scripted MON closes at three seconds.
	opts.ConnectTimeout = 2 * time.Second
	opts.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		id := p.id.Load()
		if endpoint != targetEndpoint {
			if p.holdRecovery.Load() {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			local, peer := net.Pipe()
			mon := clienttest.Peer{Role: 1, ClientID: id, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | role}
			if opts.EnableMDS {
				clienttest.MDSMonitorUntilDisconnect(t, peer, mon)
			} else {
				mon.Release, mon.FSID = 20, [16]byte{1}
				clienttest.DaemonUntilDisconnect(t, peer, mon)
			}
			return local, nil
		}
		if p.attempts.Add(1) == 1 {
			close(p.started)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-p.release:
				if p.silent != nil {
					return p.silent, nil
				}
			}
		}
		local, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Role: uint8(role), ClientID: id, Service: func(m message.Message, _ func(message.Message) error) (bool, error) {
			select {
			case p.sent <- m:
			default:
			}
			return true, nil
		}})
		return local, nil
	}
	return controltest.Dial(t, ctx, opts), p
}

// Done is evaluated when Open selects on the held setup.
type targetWaitContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (w *targetWaitContext) Done() <-chan struct{} {
	w.once.Do(func() { close(w.waiting) })
	return w.Context.Done()
}

func targetResult[T any](t *testing.T, ctx context.Context, result <-chan T) T {
	t.Helper()
	select {
	case v := <-result:
		return v
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

// socketFirstContext exposes the caller's deadline while holding back its
// cancellation signal. This forces the socket timer to win the handshake race.
type socketFirstContext struct {
	context.Context
	deadline time.Time
}

func (c socketFirstContext) Deadline() (time.Time, bool) { return c.deadline, true }

func TestConcurrentTargetOpen(t *testing.T) {
	for name, role := range map[string]uint32{"osd": ceph.EntityTypeOSD, "mds": ceph.EntityTypeMDS} {
		for _, scenario := range []string{"cancel", "close", "refused", "changed", "renewed", "deadline", "endpoint", "cancel-during-close"} {
			t.Run(name+"/"+scenario, func(t *testing.T) {
				if scenario == "deadline" || scenario == "endpoint" {
					synctest.Test(t, func(t *testing.T) { checkConcurrentTargetOpen(t, role, scenario) })
				} else {
					checkConcurrentTargetOpen(t, role, scenario)
				}
			})
		}
	}
}

func checkConcurrentTargetOpen(t *testing.T, role uint32, scenario string) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	c, p := dialTargetPeers(t, ctx, role)
	open := func(ctx context.Context) <-chan error {
		result := make(chan error, 1)
		go func() {
			var err error
			if role == ceph.EntityTypeMDS {
				_, err = mds.Open(ctx, c, mds.Target{FilesystemID: 7, Address: "v2:" + targetEndpoint + "/17"})
			} else {
				_, err = osd.Open(ctx, c, osd.Target{Address: targetEndpoint})
			}
			result <- err
		}()
		return result
	}
	owner, cancel := context.WithCancel(ctx)
	defer cancel()
	if scenario == "deadline" || scenario == "endpoint" {
		local, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		p.silent = local
		if scenario == "deadline" {
			owner = socketFirstContext{owner, time.Now().Add(time.Second)}
		}
	}
	first := open(owner)
	targetResult(t, ctx, p.started)
	wait := &targetWaitContext{Context: ctx, waiting: make(chan struct{})}
	second := open(wait)
	targetResult(t, ctx, wait.waiting)
	var wantFirst, wantSecond error
	attempts := int32(1)
	switch scenario {
	case "deadline":
		close(p.release)
		wantFirst, attempts = os.ErrDeadlineExceeded, 2
	case "endpoint":
		close(p.release)
		// The endpoint timer and its linked context have the same deadline.
		err := targetResult(t, ctx, first)
		if !errors.Is(err, os.ErrDeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("endpoint: %v", err)
		}
		if got := targetResult(t, ctx, second); got != err || owner.Err() != nil || p.attempts.Load() != 1 {
			t.Fatalf("endpoint timeout: owner %v, waiter %v, dials %d", err, got, p.attempts.Load())
		}
		return
	case "cancel-during-close":
		// Pause Close after it sets Closed and unlocks, before it cancels Ctx.
		core := client.Of(c)
		original := core.Cancel
		entered, resume := make(chan struct{}), make(chan struct{})
		core.Cancel = func() { close(entered); <-resume; original() }
		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		defer func() {
			close(resume)
			if err := targetResult(t, ctx, closed); err != nil {
				t.Error(err)
			}
		}()
		targetResult(t, ctx, entered)
		cancel()
		wantFirst, wantSecond = context.Canceled, messenger.ErrClosed
	case "cancel":
		cancel()
		wantFirst, attempts = context.Canceled, 2
	case "close":
		_ = c.Close()
		wantFirst, wantSecond = messenger.ErrClosed, messenger.ErrClosed
	case "refused":
		refusal := &ceph.AuthenticationError{Code: -13}
		// Keep the supervisor from replacing the rejection during the dial.
		p.holdRecovery.Store(true)
		client.Of(c).RejectAuthentication(refusal)
		wantFirst, wantSecond = refusal, refusal
		close(p.release)
	default:
		if scenario == "changed" {
			p.id.Store(99)
			attempts = 2
		}
		p.renew(t, ctx, c)
		close(p.release)
	}
	if err := targetResult(t, ctx, first); !errors.Is(err, wantFirst) {
		t.Fatalf("owner: %v, want %v", err, wantFirst)
	}
	if err := targetResult(t, ctx, second); !errors.Is(err, wantSecond) {
		t.Fatalf("waiter: %v, want %v", err, wantSecond)
	}
	if got := p.attempts.Load(); got != attempts {
		t.Fatalf("dials: %d, want %d", got, attempts)
	}
}

func (p *targetPeers) renew(t *testing.T, ctx context.Context, c *control.Client) {
	t.Helper()
	core := client.Of(c)
	core.Mu.Lock()
	old := core.Mon
	core.Mu.Unlock()
	old.Fail(errors.New("test: replace MON"))
	for {
		core.Mu.Lock()
		ready := core.Mon != old && core.MonReady && core.Auth.GlobalID == p.id.Load()
		changed := core.Changed
		core.Mu.Unlock()
		if ready {
			return
		}
		targetResult(t, ctx, changed)
	}
}

func TestOSDIdentityChangeDuringRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, p := dialTargetPeers(t, ctx, ceph.EntityTypeOSD)
	close(p.release)
	target := osd.Target{Address: targetEndpoint}
	o, err := osd.Open(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	request := osd.Request{MapEpoch: 5, Object: osd.Object{Pool: 1, Name: "object"}, Operations: []osd.Operation{{Code: osd.Read, Length: 1}}}
	pending := make(chan error, 1)
	go func() { _, err := o.Request(ctx, request); pending <- err }()
	targetResult(t, ctx, p.sent)
	p.id.Store(99)
	p.renew(t, ctx, c)
	var unknown *messenger.OutcomeUnknownError
	if err := targetResult(t, ctx, pending); !errors.As(err, &unknown) || !errors.Is(unknown, osd.ErrIdentityChanged) {
		t.Fatal("pending", err)
	}
	if _, err := osd.Open(ctx, c, target); !errors.Is(err, osd.ErrIdentityChanged) {
		t.Fatal("open", err)
	}
	if _, err := o.Request(ctx, request); !errors.Is(err, osd.ErrIdentityChanged) {
		t.Fatal("request", err)
	}
	if _, err := o.NextMap(ctx); !errors.Is(err, osd.ErrIdentityChanged) {
		t.Fatal("map", err)
	}
	if p.attempts.Load() != 1 {
		t.Fatal("reopened retired connection")
	}
}
