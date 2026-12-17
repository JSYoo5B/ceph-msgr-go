package control_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func TestRecoveryReadOracleRejectsMalformedReply(t *testing.T) {
	for _, mgr := range []bool{false, true} {
		name := "MON"
		if mgr {
			name = "MGR"
		}
		t.Run(name, func(t *testing.T) {
			fsid := [16]byte{1}
			options := controltest.Options(t, 20, fsid)
			var commands atomic.Uint32
			options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
				client, peer := net.Pipe()
				role, id := uint8(1), uint64(0)
				if strings.HasSuffix(endpoint, ":6800") {
					role, id = 16, 99
				}
				cfg := clienttest.Peer{Role: role, ID: id, Reply: func(m *message.Message) {
					commands.Add(1)
					m.Front = m.Front[:len(m.Front)-1]
				}}
				if role == 1 {
					cfg.FSID, cfg.Release = fsid, 20
				}
				clienttest.DaemonUntilDisconnect(t, peer, cfg)
				return client, ctx.Err()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			c, err := control.Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(c)
			read, stop := context.WithTimeout(ctx, 250*time.Millisecond)
			defer stop()
			err = fixtureRecoveryRead(read, c, mgr)
			var unknown *messenger.OutcomeUnknownError
			if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) || !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) || commands.Load() != 1 {
				t.Fatal("recovery oracle hid a malformed response by retrying it", commands.Load(), err)
			}
		})
	}
}
