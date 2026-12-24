package mds

import (
	"context"
	"errors"
	"math"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func standbySnapshot() (FSMapUpdate, StandbyTarget) {
	a := ceph.Address{Type: 2, Nonce: 17, Endpoint: netip.MustParseAddrPort("192.0.2.1:6805")}
	d := cephmds.Daemon{GID: 109, Rank: -1, State: cephmds.StateStandby, Addresses: []ceph.Address{a}}
	return FSMapUpdate{Epoch: 8, Standbys: []cephmds.Daemon{d}}, StandbyTarget{GID: d.GID, Address: a}
}

func TestStandbyCommandBinding(t *testing.T) {
	c, peers, ctx, dials := mdsTestClient(t, messenger.SecureMode)
	input := ceph.Command{JSON: []byte(`{"prefix":"raw"}`)}
	u, target := standbySnapshot()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if got, err := u.StandbyCommand(canceled, c, target, input); !errors.Is(err, context.Canceled) || got.Transaction != 0 {
		t.Fatal(got, err)
	}
	for _, change := range []func(*cephmds.Daemon){
		func(d *cephmds.Daemon) { d.GID++ },
		func(d *cephmds.Daemon) { d.Addresses[0].Nonce++ },
		func(d *cephmds.Daemon) { d.Rank = 0 },
		func(d *cephmds.Daemon) { d.State = cephmds.StateStandbyReplay },
	} {
		wrong, _ := standbySnapshot()
		change(&wrong.Standbys[0])
		if got, err := wrong.StandbyCommand(ctx, c, target, input); !errors.Is(err, ErrStandbyMismatch) || got.Transaction != 0 {
			t.Fatal(got, err)
		}
	}
	if dials.Load() != 0 {
		t.Fatal("dialed before binding")
	}
	// A stale map still names the address, but the daemon now claims rank zero.
	got, err := u.StandbyCommand(ctx, c, target, input)
	if !errors.Is(err, messenger.ErrPeerIdentity) || got.Transaction != 0 || dials.Load() != 1 {
		t.Fatal(got, err)
	}
	peer := <-peers
	select {
	case <-peer.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if len(peer.requests) != 0 {
		t.Fatal("sent to ranked peer")
	}
}

func TestStandbyCommandDelivery(t *testing.T) {
	for _, action := range []string{"cancel", "disconnect", "refused"} {
		t.Run(action, func(t *testing.T) {
			c, peers, ctx := cephfsTestClientWith(t, func(p *mdsTestPeer, _ int) {
				p.cephfs = false
				p.rank = math.MaxUint64
			})
			u, target := standbySnapshot()
			call, cancel := context.WithCancel(ctx)
			defer cancel()
			input := ceph.Command{JSON: []byte(`{"prefix":"raw"}`)}
			done := make(chan struct{})
			var got StandbyCommandResult
			var err error
			go func() { defer close(done); got, err = u.StandbyCommand(call, c, target, input) }()
			var peer *mdsTestPeer
			select {
			case peer = <-peers:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			req := peer.next(t)
			if mdsCommandWire(t, req) != string(input.JSON) {
				t.Fatal("changed raw command")
			}
			if _, err := Open(ctx, c, Target{Address: "v2:192.0.2.1:6805/17"}); !errors.Is(err, ErrAddressInUse) {
				t.Fatal("ranked overlap", err)
			}
			if _, err := u.StandbyCommand(ctx, c, target, input); !errors.Is(err, ErrAddressInUse) {
				t.Fatal("standby overlap", err)
			}
			switch action {
			case "cancel":
				cancel()
			case "disconnect":
				_ = peer.conn.Close()
			case "refused":
				peer.reply(t, req, -13, "denied", []byte{0, 255})
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if got.Transaction != req.Transaction || got.GlobalID != 42 || got.ConnectionGeneration == 0 || got.Target != target || got.Epoch != u.Epoch {
				t.Fatal(got, err)
			}
			var unknown *messenger.OutcomeUnknownError
			if action == "refused" {
				var refusal *ceph.CommandError
				if !errors.As(err, &refusal) || errors.As(err, &unknown) || got.Code != -13 || got.Message != "denied" || string(got.Data) != "\x00\xff" {
					t.Fatal(got, err)
				}
			} else if !errors.As(err, &unknown) || action == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal("lost uncertainty", err)
			}
			select {
			case <-peer.done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if len(peers) != 0 || len(peer.requests) != 0 || refOf(c).mdsConns().conns.Len() != 0 {
				t.Fatal("replayed or retained standby connection")
			}
		})
	}
}
