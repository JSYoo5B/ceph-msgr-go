package objectsession

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// readReply builds a v6 response for one READ of object in pool 1.
// The peer supplies the transaction from the request.
func readReply(data []byte) message.Message {
	e := wire.Encoder{}
	e.String("object")
	e.U8(1)
	e.U64(1)
	e.U32(0)
	e.U32(^uint32(0))
	e.U64(4)
	e.U32(0)
	e.U64(0)
	e.U32(0)
	e.U32(5)
	e.U32(1)
	e.U16(uint16(osd.Read))
	e.U32(0)
	e.U64(0)
	e.U64(uint64(len(data)))
	e.U64(0)
	e.U32(0)
	e.U32(uint32(len(data)))
	e.U32(0)
	e.U32(0)
	e.U64(0)
	e.U32(0)
	e.U64(0)
	locator := wire.Encoder{}
	locator.U64(^uint64(0))
	locator.U32(^uint32(0))
	locator.String("")
	locator.String("")
	locator.U64(^uint64(0))
	redirect := wire.Encoder{}
	redirect.Struct(6, 3, locator.Data)
	redirect.String("")
	redirect.Bytes(nil)
	e.Struct(1, 1, redirect.Data)
	e.U64(0)
	e.U64(0)
	e.U64(0)

	return message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Front: e.Data, Data: data}
}

func scriptedSession(t testing.TB, service func(message.Message, func(message.Message) error) (bool, error)) *Session[struct{}] {
	t.Helper()
	const role = uint8(ceph.EntityTypeOSD)
	client, peer := net.Pipe()
	clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Role: role, ServerFeatures: policy.OSDObjecterFeatures,
		Service: service})
	key := cephx.DecodeKey(wire.NewDecoder(clienttest.Credential()))
	auth, err := cephx.NewClient("client.test", key, ceph.EntityTypeAuth|ceph.EntityTypeMgr|ceph.EntityTypeOSD)
	if err != nil {
		t.Fatal(err)
	}
	auth.GlobalID = 42
	auth.Tickets[ceph.EntityTypeOSD] = cephx.Ticket{Key: key, SecretID: 7, Blob: []byte("opaque"), Expires: time.Now().Add(time.Hour)}
	a, err := auth.Authorizer(ceph.EntityTypeOSD)
	if err != nil {
		t.Fatal(err)
	}
	instance, err := messenger.NewInstance()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tr, err := policy.HandshakeDaemon(ctx, client, policy.DialOptions{
		Target: ceph.Address{Type: 2}, Role: role, Auth: policy.ServiceAuth{Authorizer: a},
		Mode: messenger.SecureMode, Limit: wire.DefaultLimit,
	}, policy.DaemonIdentity{
		Unbound: true, UnboundLossy: true, EntityType: role, ID: 3,
		Supported: policy.OSDObjecterFeatures, Required: policy.OSDObjecterRequiredFeatures, Instance: instance,
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := New(&daemoncore.Daemon{}, Role[struct{}]{Expire: func(err error) error { return err }}, 1)
	s := &Session[struct{}]{owner: owner, limit: wire.DefaultLimit, features: tr.Features,
		session: messenger.New(tr, messenger.Config{NextTransaction: owner.take, Replies: policy.Replies()}),
	}
	t.Cleanup(func() { _ = s.Close() })
	s.session.Start()
	return s
}
