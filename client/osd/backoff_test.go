package osd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func backoffUnitConnection() *Connection {
	ctx := context.Background()
	c := &clientRef{options: &control.Options{MaxFrameSize: 4096, OSDProfile: control.OSDProfileReplicatedPG}, core: &client.Core{Ctx: ctx, Auth: &cephx.Client{GlobalID: 7}}}
	o := &Connection{client: c, ctx: ctx, target: Target{ID: 3, Address: "192.0.2.3:6800"}, globalID: 7, generation: 11, session: messenger.New(&messenger.Transport{}, messenger.Config{})}
	c.osdConns().conns.Put(3, o)
	o.backoffState = newOSDBackoffState(4096)
	return o
}
func backoffUnitControl(t *testing.T, id uint64, op uint8) osdproto.Backoff {
	t.Helper()
	b := osdproto.Backoff{PG: osdproto.PG{Pool: 7, Seed: 3}, Shard: -1, MapEpoch: 15, ID: id, Op: op, Begin: cephosd.PGCursor{Object: "a", Pool: 7, Snap: cephosd.NoSnap}, End: cephosd.PGCursor{Object: "z", Pool: 7, Snap: cephosd.NoSnap}}
	m, err := osdproto.EncodeBackoff(b, 4096)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := osdproto.DecodeBackoff(m, 4096)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func TestOSDBackoffQueueOwnershipCancellationAndTerminal(t *testing.T) {
	o := backoffUnitConnection()
	b := o.backoffState
	first := backoffUnitControl(t, 1, cephosd.BackoffBlock)
	if err := b.accept(o, first, 11, 7); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := o.NextBackoff(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	b.stop(io.EOF)
	b.stop(messenger.ErrClosed)
	event, err := o.NextBackoff(context.Background())
	if err != nil || event.Op != cephosd.BackoffBlock || event.ID != 1 || event.MapEpoch != 15 || event.SessionGeneration != 11 || event.GlobalID != 7 || event.Source != o.target || !bytes.Equal(event.RawFront, first.RawFront) {
		t.Fatal(event, err)
	}
	event.RawFront[0] ^= 255
	event.Begin.Raw[0] ^= 255
	if bytes.Equal(event.RawFront, first.RawFront) || !bytes.Equal(event.receipt.block.RawFront, first.RawFront) || event.Begin.Raw[0] == event.receipt.block.Begin.Raw[0] {
		t.Fatal("returned event mutated retained ACK identity")
	}
	if _, err := o.NextBackoff(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatal("terminal first cause lost", err)
	}
}

func TestOSDBackoffIdentityAndNoImplicitAck(t *testing.T) {
	o := backoffUnitConnection()
	b := o.backoffState
	block := backoffUnitControl(t, 1, cephosd.BackoffBlock)
	if err := b.accept(o, block, 11, 7); err != nil {
		t.Fatal(err)
	}
	event, err := o.NextBackoff(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := o.AckBackoff(context.Background(), event); !errors.Is(err, ceph.ErrFeatures) {
		t.Fatal("ACK sent without verified writer gate", err)
	}
	if b.active[1].acked || b.active[1].acking {
		t.Fatal("receive/dequeue implicitly acknowledged")
	}
	foreign := backoffUnitConnection()
	if err := foreign.AckBackoff(context.Background(), event); !errors.Is(err, ErrBackoffIdentity) {
		t.Fatal("cross-session ACK admitted", err)
	}
	o.generation++
	if err := o.AckBackoff(context.Background(), event); !errors.Is(err, ErrBackoffIdentity) {
		t.Fatal("stale generation ACK admitted", err)
	}
	o.generation--
	conflicting := block
	conflicting.PG.Seed++
	if err := b.accept(o, conflicting, 11, 7); !errors.Is(err, message.ErrFrame) {
		t.Fatal("reused id with different PG admitted", err)
	}
	conflicting = block
	conflicting.MapEpoch++
	if err := b.accept(o, conflicting, 11, 7); !errors.Is(err, message.ErrFrame) {
		t.Fatal("reused id with changed block epoch admitted", err)
	}
	unblock := block
	unblock.Op = cephosd.BackoffUnblock
	unblock.MapEpoch++
	if err := b.accept(o, unblock, 11, 7); err != nil {
		t.Fatal("newer epoch UNBLOCK refused", err)
	}
	got, err := o.NextBackoff(context.Background())
	if err != nil || !got.Matched || len(b.active) != 1 || !b.active[1].unblocked {
		t.Fatal("unblock lost the pending ACK receipt", got, err)
	}
	b.mu.Lock()
	b.gateInstalled = true
	b.mu.Unlock()
	if err := o.beforeWriteBackoff(backoffUnitMatchingRequest(t)); !errors.Is(err, ErrBackoff) {
		t.Fatal("released pending ACK did not retain conservative gate", err)
	}
	if err := o.AckBackoff(context.Background(), event); err != nil {
		t.Fatal("late ACK after unblock refused", err)
	}
	if len(b.active) != 1 || b.activeBytes == 0 {
		t.Fatal("ACK queue admission prematurely released gate")
	}
	if err := o.beforeWriteBackoff(backoffUnitMatchingRequest(t)); !errors.Is(err, ErrBackoff) {
		t.Fatal("ahead queued object passed before ACK writer turn", err)
	}
	ackMessage, err := osdproto.EncodeBackoffAck(block, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.beforeWriteBackoff(ackMessage); err != nil {
		t.Fatal("writer rejected retained late ACK", err)
	}
	if len(b.active) != 0 || b.activeBytes != 0 {
		t.Fatal("ACK writer turn retained its released restriction")
	}

	if err := o.beforeWriteBackoff(backoffUnitMatchingRequest(t)); err != nil {
		t.Fatal("late ACK did not release local gate", err)
	}
	if err := b.accept(o, unblock, 11, 7); err != nil {
		t.Fatal(err)
	}
	got, err = o.NextBackoff(context.Background())
	if err != nil || got.Matched {
		t.Fatal("unknown unblock lost", got, err)
	}
	if err := b.accept(o, backoffUnitControl(t, 2, cephosd.BackoffAckBlock), 11, 7); !errors.Is(err, message.ErrFrame) {
		t.Fatal("server ACK direction accepted", err)
	}
}

func TestOSDBackoffBoundedActiveSetAndMatchingRangeGate(t *testing.T) {
	o := backoffUnitConnection()
	b := o.backoffState
	if err := b.accept(o, backoffUnitControl(t, 1, cephosd.BackoffBlock), 11, 7); err != nil {
		t.Fatal(err)
	}
	if err := o.beforeWriteBackoff(backoffUnitMatchingRequest(t)); err != nil {
		t.Fatal("unverified gate activated", err)
	}
	b.mu.Lock()
	b.gateInstalled = true
	b.mu.Unlock()
	if err := o.beforeWriteBackoff(backoffUnitMatchingRequest(t)); !errors.Is(err, ErrBackoff) {
		t.Fatal("active block did not refuse unsent object", err)
	}
	// The gate admits only an actually queued ACK with its exact identity.
	entry := b.active[1]
	entry.acked = true
	ackMessage, err := osdproto.EncodeBackoffAck(entry.receipt.block, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.beforeWriteBackoff(ackMessage); err != nil {
		t.Fatal("ACK blocked by object gate", err)
	}
	for i := uint64(2); i < 100; i++ {
		err := b.accept(o, backoffUnitControl(t, i, cephosd.BackoffBlock), 11, 7)
		if errors.Is(err, ErrBackoffOverflow) {
			if b.queue.Len() > 64 || b.queue.Bytes() > b.limit || len(b.active) > 64 || b.activeBytes > b.limit {
				t.Fatal("backoff budget exceeded")
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("unbounded backoff acceptance")
}

// Source admission before decode is insufficient: auth/session ownership may
// change while the bounded wire decoder runs. Publication rechecks atomically.
func TestOSDBackoffDecodedControlCannotPublishAfterIdentityChange(t *testing.T) {
	for _, kind := range []string{"authentication", "session", "owner", "closed"} {
		t.Run(kind, func(t *testing.T) {
			o := backoffUnitConnection()
			source := o.session
			decoded := backoffUnitControl(t, 1, cephosd.BackoffBlock)
			o.client.core.Mu.Lock()
			switch kind {
			case "authentication":
				o.client.core.Auth = &cephx.Client{GlobalID: 8}
			case "session":
				o.session = messenger.New(&messenger.Transport{}, messenger.Config{})
			case "owner":
				o.client.osdConns().conns.Release(o.target.ID, o)
			case "closed":
				o.closed = true
			}
			o.client.core.Mu.Unlock()
			if err := o.publishBackoff(source, decoded); err != nil {
				t.Fatal(err)
			}
			b := o.backoffState
			b.mu.Lock()
			defer b.mu.Unlock()
			if len(b.active) != 0 || b.queue.Len() != 0 {
				t.Fatal("stale decoded backoff changed live state")
			}
		})
	}
}

func TestOSDBackoffReleasedReceiptCannotAliasReusedID(t *testing.T) {
	o := backoffUnitConnection()
	b := o.backoffState
	b.gateInstalled = true
	block := backoffUnitControl(t, 1, cephosd.BackoffBlock)
	if err := b.accept(o, block, 11, 7); err != nil {
		t.Fatal(err)
	}
	original, err := o.NextBackoff(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	unblock := block
	unblock.Op = cephosd.BackoffUnblock
	if err := b.accept(o, unblock, 11, 7); err != nil {
		t.Fatal(err)
	}
	if err := b.accept(o, block, 11, 7); !errors.Is(err, message.ErrFrame) {
		t.Fatal("BLOCK reused a pending released receipt", err)
	}
	if err := o.AckBackoff(context.Background(), original); err != nil {
		t.Fatal(err)
	}
	ackMessage, err := osdproto.EncodeBackoffAck(block, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.beforeWriteBackoff(ackMessage); err != nil {
		t.Fatal(err)
	}
	if _, err := o.NextBackoff(context.Background()); err != nil {
		t.Fatal(err)
	} // UNBLOCK
	if err := b.accept(o, block, 11, 7); err != nil {
		t.Fatal(err)
	}
	replacement, err := o.NextBackoff(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if replacement.receipt == original.receipt {
		t.Fatal("reused ID aliased an old ACK receipt")
	}
	if err := o.AckBackoff(context.Background(), original); !errors.Is(err, ErrBackoffIdentity) {
		t.Fatal("stale receipt acknowledged a replacement restriction", err)
	}
	if b.active[1].acked {
		t.Fatal("replacement restriction was implicitly acknowledged")
	}
}

func TestOSDBackoffReleasedPendingAcksShareActiveBudget(t *testing.T) {
	o := backoffUnitConnection()
	b := o.backoffState
	// Drain every public event. Only unacknowledged released receipts remain;
	// they must still exhaust the same retained-set budget as active blocks.
	for id := uint64(1); id < 100; id++ {
		block := backoffUnitControl(t, id, cephosd.BackoffBlock)
		err := b.accept(o, block, 11, 7)
		if errors.Is(err, ErrBackoffOverflow) {
			if len(b.active) == 0 || len(b.active) > 64 || b.activeBytes > b.limit || b.queue.Bytes() != 0 || b.queue.Len() != 0 {
				t.Fatal("pending ACK tombstone budget is not bounded", len(b.active), b.activeBytes, b.queue.Bytes())
			}
			for _, entry := range b.active {
				if !entry.unblocked || entry.acked {
					t.Fatal("unexpected retained entry state")
				}
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := o.NextBackoff(context.Background()); err != nil {
			t.Fatal(err)
		}
		unblock := block
		unblock.Op = cephosd.BackoffUnblock
		if err := b.accept(o, unblock, 11, 7); err != nil {
			t.Fatal(err)
		}
		if _, err := o.NextBackoff(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("released pending ACK receipts escaped the aggregate bound")
}

func TestOSDBackoffEntryLimits(t *testing.T) {
	for _, name := range []string{"queue", "active", "queue bytes", "first exceeds budget"} {
		t.Run(name, func(t *testing.T) {
			o := backoffUnitConnection()
			b := newOSDBackoffState(1 << 20)
			o.backoffState = b
			count := 64
			op := uint8(cephosd.BackoffUnblock)
			if name == "active" {
				op = cephosd.BackoffBlock
			}
			if name == "first exceeds budget" {
				count = 0
				b.limit = 1
				op = cephosd.BackoffBlock
			}
			if name == "queue bytes" {
				count = 1
				block := backoffUnitControl(t, 1, op)
				b.limit = uint64(512 + len(block.RawFront) + len(block.Begin.Raw) + len(block.End.Raw))
			}
			for i := 1; i <= count+1; i++ {
				event := backoffUnitControl(t, uint64(i), op)
				err := b.accept(o, event, o.generation, o.globalID)
				if i > count {
					if !errors.Is(err, ErrBackoffOverflow) {
						t.Fatal("accepted beyond limit", i, err)
					}
					break
				}
				if err != nil {
					t.Fatal("refused within limit", i, err)
				}
				if name == "active" {
					if got, err := o.NextBackoff(t.Context()); err != nil || got.ID != uint64(i) {
						t.Fatal("draining event", got, err)
					}
				}
			}
			if name == "active" {
				if len(b.active) != count || b.queue.Len() != 0 {
					t.Fatal("active overflow changed state")
				}
			} else if b.queue.Len() != count || len(b.active) != 0 {
				t.Fatal("queue overflow changed state")
			}
		})
	}
}
