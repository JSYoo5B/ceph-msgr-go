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
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func TestMalformedCommandReplyPreservesOutputAndUnknownOutcome(t *testing.T) {
	for _, mgr := range []bool{false, true} {
		name := "MON"
		if mgr {
			name = "MGR"
		}
		t.Run(name, func(t *testing.T) {
			options := mockOptions(t, 20, [16]byte{1})
			var corrupt atomic.Bool
			corrupt.Store(true)
			var commands atomic.Int32
			options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
				client, peer := net.Pipe()
				role, id := uint8(1), uint64(0)
				if strings.HasSuffix(endpoint, ":6800") {
					role, id = 16, 99
				}
				cfg := clienttest.Peer{Role: role, ID: id, Reply: func(m *message.Message) {
					commands.Add(1)
					if corrupt.Swap(false) {
						m.Front = m.Front[:len(m.Front)-1]
					}
				}}
				if role == 1 {
					cfg.FSID, cfg.Release = [16]byte{1}, 20
				}
				clienttest.DaemonUntilDisconnect(t, peer, cfg)
				return client, ctx.Err()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(c)
			call := c.MonCommand
			if mgr {
				call = c.MgrCommand
			}
			input := []byte{0, 255, 1, 0}
			result, err := call(ctx, ceph.Command{JSON: []byte(`{"prefix":"mutation"}`), Input: input})
			var unknown *messenger.OutcomeUnknownError
			var serverError *ceph.CommandError
			if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) || errors.As(err, &serverError) || !bytes.Equal(result.Data, input) {
				t.Fatal("malformed reply lost outcome or raw output", result, err)
			}
			if _, err := call(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
				t.Fatal("new call did not recover", err)
			}
			if commands.Load() != 2 {
				t.Fatal("uncertain command was replayed", commands.Load())
			}
		})
	}
}
