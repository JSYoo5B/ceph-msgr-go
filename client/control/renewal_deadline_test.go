package control

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
)

type renewalAttempt struct {
	number int32
	at     time.Time
}

// Tickets travel through the ordinary encrypted AUTH_DONE exchange. No caller
// command or readiness wait wakes the coordinator while a renewal is due.
func renewalDeadlineOptions(t *testing.T, configure func(int32, *clienttest.Peer), failure func(int32) error) (Options, *atomic.Int32, <-chan renewalAttempt) {
	t.Helper()
	options := mockOptions(t, 20, [16]byte{1})
	var count atomic.Int32
	attempts := make(chan renewalAttempt, 16)
	var peers sync.WaitGroup
	options.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := count.Add(1)
		select {
		case attempts <- renewalAttempt{n, time.Now()}:
		default:
		}
		if failure != nil {
			if err := failure(n); err != nil {
				return nil, err
			}
		}
		cfg := clienttest.Peer{FSID: [16]byte{1}, Release: 20, Role: 1}
		if configure != nil {
			configure(n, &cfg)
		}
		client, peer := net.Pipe()
		peers.Add(1)
		go func() {
			defer peers.Done()
			peertest.Check(t, clienttest.Daemon(peer, cfg))
		}()
		return client, nil
	}
	t.Cleanup(func() {
		done := make(chan struct{})
		go func() { peers.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("ticket renewal peers did not stop")
		}
	})
	return options, &count, attempts
}

func TestFractionalTicketRenewalBeforeExpiry(t *testing.T) {
	for _, service := range []struct {
		name string
		id   uint32
	}{{"AUTH", ceph.EntityTypeAuth}, {"MGR", ceph.EntityTypeMgr}} {
		run := func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			options, _, attempts := renewalDeadlineOptions(t, func(n int32, cfg *clienttest.Peer) {
				if n != 1 {
					return
				}
				if service.id == ceph.EntityTypeAuth {
					cfg.AuthTTL = 500 * time.Millisecond
				} else {
					cfg.MgrTTL = 500 * time.Millisecond
				}
				cfg.Command = func(m message.Message) {
					if strings.Contains(string(m.Front), "hold mutation") {
						close(started)
						<-release
					}
				}
			}, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { unblock(); _ = c.Close() }()
			<-attempts // Bootstrap.
			initial := c.core.SnapshotAuth()
			ticket := initial.Tickets[service.id]
			if ticket.Expires.Sub(ticket.RenewAfter) != 125*time.Millisecond {
				t.Fatal("fractional ticket was not decoded with its renewal margin")
			}
			c.core.Mu.Lock()
			old := c.core.Mon
			c.core.Mu.Unlock()
			raw := []byte{0, 255, 1}
			done := make(chan struct {
				result ceph.Result
				err    error
			}, 1)
			go func() {
				result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"hold mutation"}`), Input: raw})
				done <- struct {
					result ceph.Result
					err    error
				}{result, err}
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			expiry := time.NewTimer(time.Until(ticket.Expires))
			defer expiry.Stop()
			select {
			case attempt := <-attempts:
				if attempt.number != 2 || attempt.at.Before(ticket.RenewAfter) || !attempt.at.Before(ticket.Expires) {
					t.Fatal("renewal attempt did not honor ticket validity", attempt, ticket.RenewAfter, ticket.Expires)
				}
			case <-expiry.C:
				t.Fatal("fractional ticket expired before the coordinator began renewal")
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			for {
				c.core.Mu.Lock()
				ready := c.core.Mon != old && c.core.MonReady && c.core.Auth.Tickets[service.id].Expires.After(ticket.Expires)
				changed := c.core.Changed
				globalID := c.core.Auth.GlobalID
				c.core.Mu.Unlock()
				if ready {
					if globalID != initial.GlobalID || old.Err() != nil {
						t.Fatal("deadline renewal discarded identity or interrupted an admitted mutation", globalID, old.Err())
					}
					break
				}
				select {
				case <-changed:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			select {
			case <-done:
				t.Fatal("renewal replayed or released a mutation before its original reply")
			default:
			}
			unblock()
			select {
			case reply := <-done:
				if reply.err != nil || reply.result.Code != 0 || reply.result.Message != "status text" || !bytes.Equal(reply.result.Data, raw) {
					t.Fatal("renewal lost the original mutation result", reply.result, reply.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		t.Run(service.name, func(t *testing.T) { synctest.Test(t, run) })
	}
}

func TestTicketRenewalDeadlineWakeAndClose(t *testing.T) {
	synctest.Test(t, testTicketRenewalDeadlineWakeAndClose)
}

func testTicketRenewalDeadlineWakeAndClose(t *testing.T) {
	options, count, attempts := renewalDeadlineOptions(t, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	<-attempts
	c.core.Mu.Lock()
	old := c.core.Mon
	c.core.Auth = connect.InvalidateAuthTickets(c.core.Auth)
	c.core.Mu.Unlock()
	c.core.WakeMonitor()
	select {
	case <-attempts:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("ticket invalidation did not interrupt the future renewal timer")
	}
	for {
		c.core.Mu.Lock()
		ready := c.core.Mon != old && c.core.MonReady && c.core.Auth.Tickets[ceph.EntityTypeAuth].RenewAfter.After(time.Now())
		changed := c.core.Changed
		c.core.Mu.Unlock()
		if ready {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		if err != nil || count.Load() != 2 {
			t.Fatal("Close retried or failed while waiting for a future renewal", count.Load(), err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Close did not interrupt the future renewal timer")
	}
}

func TestTicketRenewalDeadlineBackoff(t *testing.T) {
	synctest.Test(t, testTicketRenewalDeadlineBackoff)
}

func testTicketRenewalDeadlineBackoff(t *testing.T) {
	options, _, attempts := renewalDeadlineOptions(t, func(n int32, cfg *clienttest.Peer) {
		cfg.AuthTTL = 200 * time.Millisecond
	}, func(n int32) error {
		if n > 1 {
			return io.EOF
		}
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	<-attempts
	var previous renewalAttempt
	select {
	case previous = <-attempts:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, delay := range []time.Duration{250 * time.Millisecond, 500 * time.Millisecond} {
		// Repeated hints must not turn a failed renewal into a tight retry loop.
		func() {
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			deadline := time.NewTimer(delay + 300*time.Millisecond)
			defer deadline.Stop()
			for {
				select {
				case next := <-attempts:
					if next.at.Sub(previous.at) < delay {
						t.Fatal("wake bypassed renewal retry backoff", next.at.Sub(previous.at), delay)
					}
					previous = next
					return
				case <-ticker.C:
					c.core.WakeMonitor()
				case <-deadline.C:
					t.Fatal("renewal retry missed its backoff deadline")
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
		}()
	}
}

func TestAlreadyDueTicketRenewalDoesNotSpin(t *testing.T) {
	synctest.Test(t, testAlreadyDueTicketRenewalDoesNotSpin)
}

func testAlreadyDueTicketRenewalDoesNotSpin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var expiredSetups atomic.Int32
	options, _, attempts := renewalDeadlineOptions(t, func(_ int32, cfg *clienttest.Peer) {
		cfg.AuthTTL, cfg.MgrTTL = time.Nanosecond, time.Nanosecond
		cfg.Ident = func(ceph.Address) {
			// Advance beyond the received ticket TTL before SERVER_IDENT.
			time.Sleep(2 * time.Nanosecond)
			expiredSetups.Add(1)
		}
	}, func(n int32) error {
		if n > 6 {
			return io.EOF // Bound peers even if the coordinator regresses to spinning.
		}
		return nil
	})
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	<-attempts
	awaitPublication := func(attempt renewalAttempt) {
		for {
			c.core.Mu.Lock()
			auth, ready, changed := c.core.Auth, c.core.MonReady, c.core.Changed
			c.core.Mu.Unlock()
			if ready && auth.Tickets[ceph.EntityTypeAuth].Expires.After(attempt.at) {
				// The bootstrap proof expired before this attempt began. A
				// newer expiry therefore proves a successful renewal published.
				now := time.Now()
				for _, service := range []uint32{ceph.EntityTypeAuth, ceph.EntityTypeMgr} {
					if now.Before(auth.Tickets[service].Expires) {
						t.Fatal("test peer published a ticket before its expiration gate", attempt.number)
					}
				}
				return
			}
			select {
			case <-changed:
			case <-ctx.Done():
				t.Fatal("already-due renewal did not publish", ctx.Err())
			}
		}
	}
	var previous renewalAttempt
	select {
	case previous = <-attempts:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	awaitPublication(previous)
	for _, delay := range []time.Duration{250 * time.Millisecond, 500 * time.Millisecond} {
		select {
		case next := <-attempts:
			if next.number != previous.number+1 || next.at.Sub(previous.at) < delay {
				t.Fatal("already-due successful tickets bypassed renewal backoff", next, previous, delay)
			}
			awaitPublication(next)
			previous = next
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if expiredSetups.Load() < previous.number {
		t.Fatal("already-due renewal skipped an expiration gate", expiredSetups.Load(), previous.number)
	}
}
