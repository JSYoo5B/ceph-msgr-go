package control

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type epochFixture struct {
	monDials, mgrDials, mutations atomic.Uint32
	started                       chan struct{}
}

func epochClient(t *testing.T, initialEpoch uint32, onMonDial func(context.Context, uint32, *clienttest.Peer) error) (*Client, context.Context, *epochFixture) {
	t.Helper()
	fixture := &epochFixture{started: make(chan struct{})}
	options := mockOptions(t, 20, [16]byte{1})
	options.ConnectTimeout = 10 * time.Second
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		cfg := clienttest.Peer{Action: clienttest.ControlScript, Role: 1, FSID: [16]byte{1}, MonMap: clienttest.EpochMonMap(1, initialEpoch)}
		switch {
		case strings.HasSuffix(endpoint, ":3300"):
			round := fixture.monDials.Add(1)
			if onMonDial != nil {
				if err := onMonDial(ctx, round, &cfg); err != nil {
					return nil, err
				}
			}
		case strings.HasSuffix(endpoint, ":6800"):
			fixture.mgrDials.Add(1)
			cfg = clienttest.Peer{Role: 16, ID: 99, Action: clienttest.ControlScript}
			cfg.Command = func(m message.Message) {
				if strings.Contains(string(m.Front), "block mutation") && fixture.mutations.Add(1) == 1 {
					close(fixture.started)
				}
			}
		default:
			return nil, errors.New("unexpected auth-epoch fixture endpoint")
		}
		client, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, cfg)
		return client, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, ctx, fixture
}

func waitEpochTickets(t *testing.T, c *Client, ctx context.Context) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		state := c.Snapshot()
		if state.Monitor.Ready && state.AuthTicket.Expires.After(time.Now()) && state.MgrTicket.Expires.After(time.Now()) {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("auth-epoch renewal did not publish fresh tickets", ctx.Err())
		}
	}
}

func TestAuthEpochInvalidatesNewAuthorizersAndPreservesEstablishedManager(t *testing.T) {
	for _, established := range []bool{false, true} {
		name := "cold manager"
		if established {
			name = "established manager"
		}
		t.Run(name, func(t *testing.T) {
			renewing, release := make(chan struct{}), make(chan struct{})
			defer close(release)
			var client atomic.Pointer[Client]
			barrierHeld := make(chan bool, 1)
			c, ctx, fixture := epochClient(t, 0, func(ctx context.Context, round uint32, cfg *clienttest.Peer) error {
				if round == 3 {
					// The renewal handshake raced the key refresh: its tickets
					// must not be published before the barrier handshake.
					_, err := client.Load().core.SnapshotAuth().Authorizer(ceph.EntityTypeMgr)
					barrierHeld <- errors.Is(err, cephx.ErrTicket)
				}
				if round == 2 {
					close(renewing)
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if round > 1 {
					cfg.MonMap = clienttest.EpochMonMap(2, 7)
				}
				return nil
			})
			client.Store(c)
			var mutation <-chan error
			var cancelMutation context.CancelFunc
			if established {
				if err := c.WaitMgrReady(ctx); err != nil {
					t.Fatal(err)
				}
				cancelMutation, mutation = pendingAdmissionMutation(t, c, ctx, fixture.started)
			}
			before := c.core.SnapshotAuth()
			c.core.Mu.Lock()
			mon, mgr := c.core.Mon, c.core.Mgr
			c.core.Mu.Unlock()
			if accepted, err := c.core.HandleMap(mon, message.Message{Type: ceph.MonMapMessage, Version: 1, Front: clienttest.EpochMonMap(2, 7)}); accepted == nil || err != nil {
				t.Fatal("valid auth-epoch notification was rejected", accepted, err)
			}
			invalidated := c.core.SnapshotAuth()
			if _, err := invalidated.Authorizer(ceph.EntityTypeMgr); !errors.Is(err, cephx.ErrTicket) {
				t.Fatal("new MGR authorizer admitted a wiped service ticket", err)
			}
			if invalidated.GlobalID != before.GlobalID || !bytes.Equal(invalidated.Tickets[ceph.EntityTypeAuth].Blob, before.Tickets[ceph.EntityTypeAuth].Blob) || invalidated.Tickets[ceph.EntityTypeAuth].SecretID != before.Tickets[ceph.EntityTypeAuth].SecretID {
				t.Fatal("auth-epoch notification discarded the reclaimable AUTH proof")
			}
			select {
			case <-renewing:
			case <-ctx.Done():
				t.Fatal("auth-epoch notification did not wake ticket renewal", ctx.Err())
			}
			if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
				t.Fatal("ticket invalidation interrupted the healthy MON", err)
			}
			if established {
				if mgr.Err() != nil {
					t.Fatal("ticket invalidation failed the established MGR", mgr.Err())
				}
				select {
				case err := <-mutation:
					t.Fatal("ticket invalidation interrupted a started mutation", err)
				default:
				}
			} else {
				wait, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
				_, err := c.MgrCommand(wait, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
				cancel()
				var unknown *messenger.OutcomeUnknownError
				if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &unknown) || fixture.mgrDials.Load() != 0 {
					t.Fatal("cold MGR did not wait locally for renewed service ticket", err, fixture.mgrDials.Load())
				}
			}
			select {
			case release <- struct{}{}:
			case <-ctx.Done():
				t.Fatal("held dial ended before release", ctx.Err())
			}
			waitEpochTickets(t, c, ctx)
			// One renewal handshake plus one barrier handshake to the same MON:
			// the first MonMap reply proves that MON applied the new keys only
			// after the renewal's tickets were minted.
			if c.Snapshot().GlobalID != before.GlobalID || fixture.monDials.Load() != 3 {
				t.Fatal("auth-epoch renewal reset identity or did not authenticate once past the key refresh", fixture.monDials.Load())
			}
			if held := clienttest.Receive(t, barrierHeld); !held {
				t.Fatal("tickets minted before the key refresh barrier were published")
			}
			input := []byte{0, 255, 1}
			if result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`), Input: input}); err != nil || !bytes.Equal(result.Data, input) {
				t.Fatal("renewed epoch could not serve a new raw MGR command", result, err)
			}
			if established {
				c.core.Mu.Lock()
				preserved := c.core.Mgr == mgr
				c.core.Mu.Unlock()
				if !preserved || mgr.Err() != nil {
					t.Fatal("successful ticket renewal replaced the healthy MGR")
				}
				cancelMutation()
				var unknown *messenger.OutcomeUnknownError
				if err := admissionResult(t, ctx, mutation); !errors.Is(err, context.Canceled) || !errors.As(err, &unknown) || fixture.mutations.Load() != 1 {
					t.Fatal("established mutation lost uncertainty or was replayed", err, fixture.mutations.Load())
				}
			}
		})
	}
}

func TestAuthEpochCandidateCannotRestoreInvalidTickets(t *testing.T) {
	for _, lagging := range []bool{false, true} {
		name, initialEpoch := "advance after authentication", uint32(7)
		if lagging {
			name, initialEpoch = "lagging candidate map", 8
		}
		t.Run(name, func(t *testing.T) {
			refreshing, release := make(chan struct{}), make(chan struct{})
			defer close(release)
			c, ctx, fixture := epochClient(t, initialEpoch, func(ctx context.Context, round uint32, cfg *clienttest.Peer) error {
				if round == 2 {
					cfg.MonMap = clienttest.EpochMonMap(2, 8)
					if lagging {
						cfg.MonMap = clienttest.EpochMonMap(1, 7)
					}
				}
				if round == 3 {
					close(refreshing)
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
					cfg.MonMap = clienttest.EpochMonMap(2, 8)
				}
				return nil
			})
			initial := c.core.SnapshotAuth()
			if _, err := initial.Authorizer(ceph.EntityTypeMgr); err != nil || fixture.monDials.Load() != 1 {
				t.Fatal("initial nonzero auth epoch invalidated newly authenticated tickets", err)
			}
			c.core.Mu.Lock()
			firstMonitor := c.core.Mon
			c.core.Mu.Unlock()
			if lagging {
				if _, err := c.core.HandleMap(firstMonitor, message.Message{Type: ceph.MonMapMessage, Version: 1, Front: clienttest.EpochMonMap(2, 8)}); err != nil {
					t.Fatal(err)
				}
			}
			// Trigger one ordinary renewal. Its AUTH exchange completes before
			// the candidate sends the changed/lagging MonMap over the wire.
			updated := c.core.SnapshotAuth()
			ticket := updated.Tickets[ceph.EntityTypeAuth]
			ticket.RenewAfter = time.Now().Add(-time.Second)
			updated.Tickets[ceph.EntityTypeAuth] = ticket
			c.core.Mu.Lock()
			c.core.Auth = updated
			c.core.Mu.Unlock()
			c.core.WakeMonitor()
			select {
			case <-refreshing:
			case <-ctx.Done():
				t.Fatal("candidate publication resurrected older-epoch tickets", ctx.Err(), fixture.monDials.Load())
			}
			if _, err := c.core.SnapshotAuth().Authorizer(ceph.EntityTypeMgr); !errors.Is(err, cephx.ErrTicket) {
				t.Fatal("candidate restored invalidated MGR authorizer admission", err)
			}
			wait, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
			err := c.WaitMgrReady(wait)
			cancel()
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &unknown) || fixture.mgrDials.Load() != 0 {
				t.Fatal("candidate let a cold MGR use older-epoch credentials", err)
			}
			select {
			case release <- struct{}{}:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			waitEpochTickets(t, c, ctx)
			if c.Snapshot().GlobalID != initial.GlobalID || fixture.monDials.Load() != 3 {
				t.Fatal("epoch fencing reset identity or caused repeated invalidation")
			}
			c.core.Mu.Lock()
			auth := c.core.Auth
			c.core.Mu.Unlock()
			if accepted, err := c.core.HandleMap(firstMonitor, message.Message{Type: ceph.MonMapMessage, Version: 1, Front: clienttest.EpochMonMap(99, 99)}); accepted != nil || err != nil {
				t.Fatal("superseded MON could invalidate current tickets", accepted, err)
			}
			c.core.Mu.Lock()
			preserved := c.core.Auth == auth
			c.core.Mu.Unlock()
			if !preserved {
				t.Fatal("superseded MON changed current epoch credentials")
			}
			if err := c.WaitMgrReady(ctx); err != nil || fixture.mgrDials.Load() != 1 {
				t.Fatal("fenced renewal could not establish a new MGR", err)
			}
		})
	}
}
