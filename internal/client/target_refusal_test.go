package client_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
)

func TestTargetRefusedAuthorizer(t *testing.T) {
	for name, role := range map[string]uint32{"osd": ceph.EntityTypeOSD, "mds": ceph.EntityTypeMDS} {
		for _, scenario := range []string{"recover", "deadline"} {
			t.Run(name+"/"+scenario, func(t *testing.T) {
				const endpoint = "192.0.2.1:6805"
				options := controltest.Options(t, 20, [16]byte{1})
				options.EnableOSD = role == ceph.EntityTypeOSD
				options.EnableMDS = role == ceph.EntityTypeMDS
				var attempts atomic.Int32
				options.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					local, peer := net.Pipe()
					if addr != endpoint {
						mon := clienttest.Peer{Role: 1, Release: 20, FSID: [16]byte{1}, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | role}
						if options.EnableMDS {
							clienttest.MDSMonitorUntilDisconnect(t, peer, clienttest.Peer{Role: 1, Services: mon.Services})
						} else {
							clienttest.DaemonUntilDisconnect(t, peer, mon)
						}
					} else if attempts.Add(1) <= 2 || scenario == "deadline" {
						messengertest.PeerUntilDisconnect(t, peer, messengertest.FixtureAuth{}, messengertest.PeerConfig{PeerRole: uint8(role)})
					} else {
						clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Role: uint8(role)})
					}
					return local, nil
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				c := controltest.Dial(t, ctx, options)
				if scenario == "deadline" {
					wait, stop := context.WithTimeout(ctx, 500*time.Millisecond)
					defer stop()
					ctx = wait
				}

				var err error
				if options.EnableOSD {
					_, err = osd.Open(ctx, c, osd.Target{Address: endpoint})
				} else {
					_, err = mds.Open(ctx, c, mds.Target{FilesystemID: 7, Address: "v2:" + endpoint + "/17"})
				}
				if scenario == "deadline" {
					var refused *ceph.AuthenticationError
					if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &refused) || refused.Code != -13 || attempts.Load() < 2 {
						t.Fatal(err, attempts.Load())
					}
				} else if err != nil || attempts.Load() != 3 {
					t.Fatal(err, attempts.Load())
				}
				if state := c.Snapshot(); state.AuthRejection != nil || !state.Monitor.Ready {
					t.Fatal("service refusal changed MON admission")
				}
			})
		}
	}
}
