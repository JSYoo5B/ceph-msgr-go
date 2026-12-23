package control

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestPoolStatsCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fsid := ceph.FSID{1, 2, 3}
	opts := mockOptions(t, 20, fsid)
	opts.MaxFrameSize = 1 << 20
	dial := opts.DialContext
	opts.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if endpoint != opts.Monitors[0] {
			return dial(ctx, network, endpoint)
		}
		local, remote := net.Pipe()
		count := 0
		clienttest.DaemonUntilDisconnect(t, remote, clienttest.Peer{Role: 1, Release: 20, FSID: fsid, Action: func(m message.Message) clienttest.Action {
			if m.Type == ceph.GetPoolStatsMessage {
				count++
				if m.Transaction == 0 {
					t.Error("missing TID")
				}
				if count == 1 {
					return clienttest.Ignore
				}
			}
			return clienttest.Reply
		}, Reply: func(m *message.Message) {
			if m.Type == ceph.GetPoolStatsReplyMessage && count == 3 {
				m.Front[18] ^= 1
			}
		}})
		return local, nil
	}
	c, err := Dial(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	for _, names := range [][]string{nil, {""}} {
		if _, err := c.PoolStats(ctx, names); !errors.Is(err, ceph.ErrMonMessageContent) {
			t.Fatal(err)
		}
	}
	if _, err := c.PoolStats(ctx, []string{strings.Repeat("a", 1<<20)}); !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal(err)
	}
	names := []string{"missing"}
	wait, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	_, err = c.PoolStats(wait, names)
	stop()
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	got, err := c.PoolStats(ctx, names)
	if err != nil || got.Version != 41 || !got.PerPool || len(got.Pools) != 0 {
		t.Fatal(got, err)
	}
	if _, err := c.PoolStats(ctx, names); !errors.Is(err, message.ErrFrame) || !errors.As(err, &unknown) {
		t.Fatal("wrong FSID", err)
	}
}
