package objectsession

import (
	"bytes"
	"errors"
	"fmt"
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

// The synthetic v6 peer and framing share the measured process.
// Build the fixed read reply once and echo the actual transaction.
func benchmarkReadReply(data []byte) message.Message {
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

func benchmarkSession(b *testing.B, reply message.Message) *Session[struct{}] {
	b.Helper()
	return scriptedSession(b, func(m message.Message, send func(message.Message) error) (bool, error) {
		if m.Type != ceph.OSDOpMessage || m.Version != 6 || m.Transaction == 0 {
			return true, errors.New("unexpected object request")
		}
		response := reply
		response.Transaction = m.Transaction
		return true, send(response)
	})
}

func scriptedSession(b testing.TB, service func(message.Message, func(message.Message) error) (bool, error)) *Session[struct{}] {
	b.Helper()
	const role = uint8(ceph.EntityTypeOSD)
	client, peer := net.Pipe()
	clienttest.DaemonUntilDisconnect(b, peer, clienttest.Peer{Role: role, ServerFeatures: policy.OSDObjecterFeatures,
		Service: service})
	key := cephx.DecodeKey(wire.NewDecoder(clienttest.Credential()))
	auth, err := cephx.NewClient("client.test", key, ceph.EntityTypeAuth|ceph.EntityTypeMgr|ceph.EntityTypeOSD)
	if err != nil {
		b.Fatal(err)
	}
	auth.GlobalID = 42
	auth.Tickets[ceph.EntityTypeOSD] = cephx.Ticket{Key: key, SecretID: 7, Blob: []byte("opaque"), Expires: time.Now().Add(time.Hour)}
	a, err := auth.Authorizer(ceph.EntityTypeOSD)
	if err != nil {
		b.Fatal(err)
	}
	instance, err := messenger.NewInstance()
	if err != nil {
		b.Fatal(err)
	}
	tr, err := policy.HandshakeDaemon(b.Context(), client, policy.DialOptions{
		Target: ceph.Address{Type: 2}, Role: role, Auth: policy.ServiceAuth{Authorizer: a},
		Mode: messenger.SecureMode, Limit: wire.DefaultLimit,
	}, policy.DaemonIdentity{
		Unbound: true, UnboundLossy: true, EntityType: role, ID: 3,
		Supported: policy.OSDObjecterFeatures, Required: policy.OSDObjecterRequiredFeatures, Instance: instance,
	})
	if err != nil {
		b.Fatal(err)
	}
	owner := New(&daemoncore.Daemon{}, Role[struct{}]{Expire: func(err error) error { return err }}, 1)
	s := &Session[struct{}]{owner: owner, limit: wire.DefaultLimit, features: tr.Features,
		session: messenger.New(tr, messenger.Config{NextTransaction: owner.take, Replies: policy.Replies()}),
	}
	b.Cleanup(func() { _ = s.Close() })
	s.session.Start()
	return s
}

func BenchmarkSessionRead(b *testing.B) {
	for _, size := range []int{4096, 1 << 20} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			data := bytes.Repeat([]byte{42}, size)
			s := benchmarkSession(b, benchmarkReadReply(data))
			req := osd.Request{Object: osd.Object{Pool: 1, Name: "object"}, MapEpoch: 5,
				Operations: []osd.Operation{{Code: osd.Read, Length: uint64(size)}}}
			ctx := b.Context()
			b.SetBytes(int64(size))
			b.ReportAllocs()
			var tid uint64
			for b.Loop() {
				got, err := s.Request(ctx, req)
				tid++
				if err != nil || got.Transaction != tid || len(got.Operations) != 1 || !bytes.Equal(got.Operations[0].Data, data) {
					b.Fatalf("read transaction %d: %v", tid, err)
				}
			}
		})
	}
}
