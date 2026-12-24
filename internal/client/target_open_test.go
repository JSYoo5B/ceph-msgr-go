package client_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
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
	sent             chan message.Message
}

func dialTargetPeers(t *testing.T, ctx context.Context, role uint32) (*control.Client, *targetPeers) {
	t.Helper()
	p := &targetPeers{started: make(chan struct{}), release: make(chan struct{}), sent: make(chan message.Message, 1)}
	p.id.Store(42)
	opts := controltest.Options(t, 20, [16]byte{1})
	opts.EnableMDS, opts.EnableOSD = role == ceph.EntityTypeMDS, role == ceph.EntityTypeOSD
	opts.ConnectTimeout = 4 * time.Second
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

func TestConcurrentTargetOpen(t *testing.T) {
	for name, role := range map[string]uint32{"osd": ceph.EntityTypeOSD, "mds": ceph.EntityTypeMDS} {
		for _, scenario := range []string{"cancel", "close", "refused", "changed", "renewed"} {
			t.Run(name+"/"+scenario, func(t *testing.T) {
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
				first := open(owner)
				targetResult(t, ctx, p.started)
				wait := &targetWaitContext{Context: ctx, waiting: make(chan struct{})}
				second := open(wait)
				targetResult(t, ctx, wait.waiting)
				var wantFirst, wantSecond error
				attempts := int32(1)
				switch scenario {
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
			})
		}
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
