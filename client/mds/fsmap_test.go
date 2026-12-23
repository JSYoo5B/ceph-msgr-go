package mds

import (
	"context"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func emptyFullMap(epoch uint32) message.Message {
	var front, body wire.Encoder
	body.U32(epoch)
	body.Raw(make([]byte, 12+36+1+4*4+1+8))
	front.U32(epoch)
	front.Struct(8, 6, body.Data)
	return message.Message{Type: ceph.FSMapMessage, Version: 1, CompatVersion: 1, Front: front.Data}
}

func TestFullMapOneTimeAndFollow(t *testing.T) {
	c, ctx, peers := monMDSMapsTestFixture(t)
	p := monMDSMapsTestNextPeer(t, ctx, peers)
	disabled := controltest.Dial(t, ctx, controltest.Options(t, 20, [16]byte{1}))
	if _, err := WatchFSMap(ctx, disabled, FSMapOptions{}); !errors.Is(err, ErrDisabled) || !errors.Is(err, ceph.ErrFeatures) {
		t.Fatal(err)
	}
	for _, limit := range []uint32{1023, 1<<30 + 1} {
		if _, err := WatchFSMap(ctx, c, FSMapOptions{MaxBufferedBytes: limit}); err == nil {
			t.Fatal("accepted limit", limit)
		}
	}
	once, err := WatchFSMap(ctx, c, FSMapOptions{Once: true, StartEpoch: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(once)
	select {
	case sub := <-p.subscriptions:
		if sub.topic != "fsmap" || sub.flags != 1 || sub.next != 3 {
			t.Fatal(sub)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := WatchFSMap(ctx, c, FSMapOptions{}); !errors.Is(err, ErrFSMapWatchActive) {
		t.Fatal(err)
	}
	p.send(t, ctx, emptyFullMap(2))
	p.send(t, ctx, emptyFullMap(4))
	if first, err := once.Next(ctx); err != nil || first.Epoch != 4 {
		t.Fatal(first, err)
	}
	if _, err := once.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	life, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := WatchFSMap(life, c, FSMapOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	p.subscription(t, ctx, "fsmap", 0)
	directory, err := WatchFSMapUser(ctx, c, FSMapUserOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p.subscription(t, ctx, "fsmap.user", 0)
	p.send(t, ctx, mdsMapsTestMessage(t, false, 42))
	for _, epoch := range []uint32{7, 7, 6} {
		p.send(t, ctx, emptyFullMap(epoch))
	}
	monMDSMapsTestBarrier(t, ctx, c)
	if got, err := directory.Next(ctx); err != nil || got.Epoch != 42 {
		t.Fatal(got, err)
	}
	cleanuptest.Close(directory)
	_ = p.conn.Close()
	p = monMDSMapsTestNextPeer(t, ctx, peers)
	p.subscription(t, ctx, "fsmap", 8)
	p.send(t, ctx, emptyFullMap(10))
	monMDSMapsTestBarrier(t, ctx, c)
	cancel()
	first, err := stream.Next(ctx)
	if err != nil || first.Epoch != 7 || first.SourceGeneration == 0 {
		t.Fatal(first, err)
	}
	second, err := stream.Next(ctx)
	if err != nil || second.Epoch != 10 || second.SourceGeneration <= first.SourceGeneration {
		t.Fatal(second, err)
	}
	if _, err := stream.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestFullMapTerminalDrain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit uint32
		count int
		cause error
	}{
		{"bytes", 1024, 0, ErrMapWatchOverflow},
		{"fifo", 1 << 20, 64, ErrMapWatchOverflow},
		{"epoch", 0, 1, ErrMapEpochExhausted},
		{"malformed", 0, 1, message.ErrFrame},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, ctx, peers := monMDSMapsTestFixture(t)
			p := monMDSMapsTestNextPeer(t, ctx, peers)
			s, err := WatchFSMap(ctx, c, FSMapOptions{MaxBufferedBytes: tc.limit})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(s)
			p.subscription(t, ctx, "fsmap", 0)
			for i := 1; i <= tc.count; i++ {
				epoch := uint32(i)
				if tc.name == "epoch" {
					epoch = math.MaxUint32
				}
				p.send(t, ctx, emptyFullMap(epoch))
			}
			if tc.cause == ErrMapWatchOverflow {
				p.send(t, ctx, emptyFullMap(65))
			}
			if tc.name == "malformed" {
				m := emptyFullMap(2)
				m.Front[0]++
				p.send(t, ctx, m)
			}
			select {
			case <-s.watch.done:
			case <-ctx.Done():
				t.Fatal("stream did not terminate before drain", ctx.Err())
			}
			for range tc.count {
				if _, err := s.Next(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Next(ctx); !errors.Is(err, tc.cause) {
				t.Fatal(err)
			}
		})
	}
}
