package mon

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestMonEndpointBoundsOpenClients(t *testing.T) {
	adminKey := monTestKey(t, cephx.AES256K, 0x11)
	keys := &fixedKeyServer{admin: adminKey, auth: ServiceSecret{ID: 3, Secret: monTestKey(t, cephx.AES256K, 0x21), TTL: time.Hour},
		mon: ServiceSecret{ID: 4, Secret: monTestKey(t, cephx.AES256K, 0x22), TTL: time.Hour}}
	f := newMonRoleFixtureWith(t, 2, monTestKey(t, cephx.AES256K, 0x31), keys, admitMonPeer, func(o *EndpointOptions) { o.MaxPeers = 1 })
	client, err := cephx.NewClient("client.admin", cephx.FromKey(adminKey), 0)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", f.addr.Endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	target := slices.Clone([]ceph.Address{f.addr})[0]
	tr, err := policy.Handshake(context.Background(), conn, target, 1, 2, policy.MonAuth{Client: client}, messenger.SecureMode, 1<<20, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(tr.Conn)
	p := accepted(t, f.listener)
	defer cleanuptest.Close(p)
	if f.listener.State().Open != 1 {
		t.Fatal(f.listener.State())
	}
	client, err = cephx.NewClient("client.admin", cephx.FromKey(adminKey), 0)
	if err != nil {
		t.Fatal(err)
	}
	conn, err = net.Dial("tcp", f.addr.Endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err = policy.Handshake(ctx, conn, target, 1, 2, policy.MonAuth{Client: client}, messenger.SecureMode, 1<<20, 5*time.Second); err == nil {
		t.Fatal("second client admitted")
	}
	r, err := f.listener.WaitRefusal(ctx, 0)
	if err != nil || !r.Refused || !errors.Is(r.Err, errPeersFull) {
		t.Fatal(r, err)
	}
}
