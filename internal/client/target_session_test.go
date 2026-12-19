package client

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestTargetSessionPublication(t *testing.T) {
	for name, role := range map[string]uint32{"osd": ceph.EntityTypeOSD, "mds": ceph.EntityTypeMDS} {
		for _, kind := range []string{"invalid", "stale"} {
			t.Run(name+"/"+kind, func(t *testing.T) {
				key, _ := clienttest.CredentialKey(t)
				auth, err := cephx.NewClient("client.unit", cephx.FromKey(key), ceph.EntityTypeAuth|ceph.EntityTypeMgr|role)
				if err != nil {
					t.Fatal(err)
				}
				auth.GlobalID = 42
				auth.Tickets[role] = cephx.Ticket{Expires: time.Now().Add(time.Hour)}
				c := &Core{Ctx: t.Context(), Auth: auth, Mon: new(messenger.Session), MonReady: true, Sessions: make(map[*messenger.Session]struct{}), Config: Config{ConnectTimeout: time.Second}}
				if kind == "invalid" {
					c.Config.KeepaliveInterval = time.Second
					c.Config.KeepaliveTimeout = time.Second
				}
				local, peer := net.Pipe()
				defer func() { _ = peer.Close() }()
				closed := false
				var bound *messenger.Session
				notified := make(chan error, 1)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				err = c.ConnectTarget(ctx, TargetState{Closed: &closed}, role, func(context.Context, *cephx.Authorizer) (*messenger.Transport, error) {
					return &messenger.Transport{Conn: local, GlobalID: auth.GlobalID}, nil
				}, func(*messenger.Transport, uint64) (messenger.Config, func(*messenger.Session)) {
					config := c.SessionConfig()
					config.OnClose = func(err error) { notified <- err }
					closed = kind == "stale"
					return config, func(s *messenger.Session) { bound = s }
				})
				if err == nil || errors.Is(err, messenger.ErrClosed) != (kind == "stale") || bound != nil || len(c.Sessions) != 0 || len(notified) != 0 {
					t.Fatalf("unpublished target: err=%v bound=%p sessions=%d callbacks=%d", err, bound, len(c.Sessions), len(notified))
				}
				if err := peer.SetDeadline(time.Now()); err == nil {
					t.Fatal("transport left open")
				}
			})
		}
	}
}
