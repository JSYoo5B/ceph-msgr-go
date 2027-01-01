package osd

import (
	"bytes"
	"context"
	"errors"
	"testing"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Client operation traffic on the OSD role's public session against a Go
// client-shaped peer. The peer's MOSDOp comes from this repository's own
// client encoder and its view of the replies from the client decoders.
// internal/proto/osd.TestServerRequestDecodesNative and
// internal/proto/osd.TestServerEncodersMatchNative use native vectors. The
// stock-client run in TestCephOSDRoleClientTrafficIntegration provides
// independent live evidence.

func publicTrafficSession(t *testing.T, supported uint64) (*daemontest.OSDPeer, *PeerSession) {
	t.Helper()
	f := newPeerListenerFixture(t, allowPeer)
	client, err := f.dial(t, daemontest.OSDPeerConfig{Client: true, GlobalID: 4100, Supported: supported})
	if err != nil {
		t.Fatal(err)
	}
	server, err := f.listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

// allFeatures is a Tentacle peer's CEPH_FEATURES_ALL as far as this test
// needs: every bit the public mask offers.
const allFeatures = policy.OSDPublicFeatures | 1<<35

func testRequest(t *testing.T, features uint64, transaction uint64) message.Message {
	t.Helper()
	m, err := osdproto.EncodeRequestV9(osdproto.RoutedRequest{PG: osdproto.PG{Pool: 5, Seed: 0x15}, Shard: -1, Request: osdproto.Request{
		ClientInc: 7, MapEpoch: 77, Locator: cephosd.Locator{Pool: 5, Namespace: "ns", Hash: -1}, Object: "go-obj", Hash: 0x8c3d2115,
		Operations: []osdproto.Operation{{Code: ceph.OSDOpWrite, Offset: 4096, Length: 5, Data: []byte("hello")}, {Code: ceph.OSDOpRead, Length: 16}},
	}}, features, 0)
	if err != nil {
		t.Fatal(err)
	}
	m.Sequence, m.Transaction = 1, transaction
	return m
}

func TestOSDPublicSessionCarriesClientOperations(t *testing.T) {
	client, server := publicTrafficSession(t, allFeatures)
	id := server.Identity()
	if id.Features&policy.OSDPublicFeatures != policy.OSDPublicFeatures {
		t.Fatalf("negotiated %#x lacks part of the public mask", id.Features)
	}
	client.Message(t, testRequest(t, id.Features, 0x1122))
	in, err := server.Next(daemontest.Bounded(t))
	if err != nil || in.ClientOp == nil {
		t.Fatal("operation", in, err)
	}
	op := in.ClientOp
	if op.Transaction != 0x1122 || op.Version != 9 || op.PG != (osdclient.PG{Pool: 5, Seed: 0x15}) || op.Shard != -1 || op.MapEpoch != 77 ||
		op.Object != "go-obj" || op.Locator != (cephosd.Locator{Pool: 5, Namespace: "ns", Hash: -1}) || op.Hash != 0x8c3d2115 ||
		len(op.Operations) != 2 || string(op.Operations[0].Payload) != "hello" || op.Operations[1].Code != ceph.OSDOpRead ||
		op.Generation != id.Generation || len(op.OTEL) != 7 {
		t.Fatalf("decoded operation %+v", op)
	}
	// The stock client leaves the request ID empty but for its incarnation;
	// the effective ID names the session's presented client and the TID.
	if op.ReqID != (ReqID{Inc: 7}) || op.EffectiveReqID != (ReqID{NameType: uint8(ceph.EntityTypeClient), NameNum: 4100, TID: 0x1122, Inc: 7}) {
		t.Fatal("request IDs", op.ReqID, op.EffectiveReqID)
	}
	if !bytes.Equal(in.Front, testRequest(t, id.Features, 0x1122).Front) {
		t.Fatal("raw front differs from the written one")
	}
	reply := ClientOpReply{Object: "go-obj", PG: op.PG, Flags: cephosd.FlagAck | cephosd.FlagOnDisk, MapEpoch: 78,
		ReplayVersion: osdclient.Version{Epoch: 78, Version: 1234}, BadReplayVersion: osdclient.Version{Epoch: 78, Version: 1234}, UserVersion: 1234,
		Operations: []cephosd.ReplyOperation{{Code: op.Operations[0].Code, Union: op.Operations[0].Union},
			{Code: op.Operations[1].Code, Union: op.Operations[1].Union, Output: []byte("0123456789abcdef")}}}
	if err := op.Reply(daemontest.Bounded(t), reply); err != nil {
		t.Fatal(err)
	}
	if err := op.Reply(daemontest.Bounded(t), reply); !errors.Is(err, ErrReplyDone) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("second reply", err)
	}
	got := client.Next(t)
	decoded, err := osdproto.DecodeReplyV8(got, 0)
	if err != nil || got.Transaction != 0x1122 || decoded.UserVersion != 1234 || decoded.MapEpoch != 78 ||
		len(decoded.Operations) != 2 || string(decoded.Operations[1].Data) != "0123456789abcdef" || !decoded.OnDisk() {
		t.Fatal("client view of the reply", decoded, err)
	}

	// MCommand and its reply, with the received TID.
	cmd := wire.Encoder{}
	cmd.Raw(make([]byte, 16))
	cmd.U32(1)
	cmd.String(`{"prefix": "version"}`)
	client.Message(t, message.Message{Sequence: 2, Transaction: 0x55, Type: ceph.TellCommandMessage, Version: 1, CompatVersion: 1, Front: cmd.Data, Data: []byte("in")})
	in, err = server.Next(daemontest.Bounded(t))
	if err != nil || in.Command == nil || in.Command.Transaction != 0x55 || len(in.Command.Command) != 1 || string(in.Command.Input) != "in" {
		t.Fatal("command", in, err)
	}
	if err := in.Command.Reply(daemontest.Bounded(t), -13, "permission denied", []byte("out")); err != nil {
		t.Fatal(err)
	}
	if got := client.Next(t); got.Type != ceph.TellCommandReplyMessage || got.Transaction != 0x55 || string(got.Data) != "out" {
		t.Fatal("command reply", got)
	}

	// Backoff, both directions, and watch events and maps out.
	block := ClientBackoff{PG: op.PG, Shard: -1, MapEpoch: 77, Op: cephosd.BackoffBlock, ID: 9,
		Begin: cephosd.PGCursor{Object: "a", Hash: 0x15, Pool: 5, Snap: cephosd.NoSnap}, End: cephosd.PGCursor{Object: "z", Hash: 0x80000015, Pool: 5, Snap: cephosd.NoSnap}}
	if err := server.SendBackoff(daemontest.Bounded(t), block); err != nil {
		t.Fatal(err)
	}
	b, err := osdproto.DecodeBackoff(client.Next(t), 0)
	if err != nil || b.Op != cephosd.BackoffBlock || b.ID != 9 || b.Begin.Object != "a" {
		t.Fatal("block", b, err)
	}
	ack, err := osdproto.EncodeBackoffAck(b, 0)
	if err != nil {
		t.Fatal(err)
	}
	ack.Sequence = 3
	client.Message(t, ack)
	if in, err = server.Next(daemontest.Bounded(t)); err != nil || in.Backoff == nil || in.Backoff.Op != cephosd.BackoffAckBlock || in.Backoff.ID != 9 {
		t.Fatal("ack", in, err)
	}
	if err := server.SendBackoff(daemontest.Bounded(t), ClientBackoff{Op: cephosd.BackoffAckBlock}); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("an OSD does not send ACK_BLOCK", err)
	}
	if err := server.SendWatchNotify(daemontest.Bounded(t), cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Cookie: 1, NotifyID: 2, ReturnCode: -110,
		Replies: []cephosd.NotifyReply{{NotifyIdentity: cephosd.NotifyIdentity{GlobalID: 4100, Cookie: 1}, Data: []byte("pong")}},
		Missed:  []cephosd.NotifyIdentity{{GlobalID: 4200, Cookie: 3}}}); err != nil {
		t.Fatal(err)
	}
	event, err := osdproto.DecodeWatchEvent(client.Next(t), 0)
	if err != nil || event.Opcode != cephosd.WatchEventComplete || len(event.Replies) != 1 || string(event.Replies[0].Data) != "pong" || len(event.Missed) != 1 {
		t.Fatal("watch completion", event, err)
	}
	share := MapShare{FSID: [16]byte{1}, OldestMap: 60, NewestMap: 80, FullMaps: []cephmaps.OSDBlob{{Epoch: 80, Data: []byte("map")}}}
	if err := server.SendOSDMap(daemontest.Bounded(t), share); err != nil {
		t.Fatal(err)
	}
	if m, err := maps.DecodeOSDMessage(client.Next(t), 0); err != nil || m.NewestMap != 80 || len(m.FullMaps) != 1 {
		t.Fatal("map", m, err)
	}
	// Malformed content is never written.
	if err := server.SendOSDMap(daemontest.Bounded(t), MapShare{}); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("a map share without FSID", err)
	}
	// A ping is delivered raw.
	client.Message(t, message.Message{Sequence: 4, Type: 2, Version: 1, CompatVersion: 1})
	if in, err = server.Next(daemontest.Bounded(t)); err != nil || in.Type != 2 || in.ClientOp != nil {
		t.Fatal("ping", in, err)
	}
	// Leave a distinct operation unanswered until the session ends.
	last := testRequest(t, id.Features, 0x1123)
	last.Sequence = 5
	client.Message(t, last)
	in, err = server.Next(daemontest.Bounded(t))
	if err != nil || in.ClientOp == nil || in.ClientOp.Transaction != last.Transaction {
		t.Fatal("last operation", in, err)
	}
	_ = server.Close()
	if err := in.ClientOp.Reply(daemontest.Bounded(t), reply); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, messenger.ErrNotSent) || errors.Is(err, ErrReplyDone) {
		t.Fatal("first reply after Close", err)
	}
	if err := in.ClientOp.Reply(daemontest.Bounded(t), reply); !errors.Is(err, ErrReplyDone) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("duplicate after expiry", err)
	}
	if err := op.Reply(context.Background(), reply); !errors.Is(err, ErrReplyDone) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("reply after a written reply", err)
	}
	if err := server.SendWatchNotify(daemontest.Bounded(t), cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventNotify}); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send after Close", err)
	}
}

func TestOSDPublicSessionAdmitsTheVersionsWrittenForItsFeatures(t *testing.T) {
	// Without SERVER_SQUID a Tentacle peer writes MOSDOp 8; a 9 there
	// ends the session with a dedicated cause.
	noSquid := allFeatures &^ (1 << 49)
	client, server := publicTrafficSession(t, noSquid)
	m := testRequest(t, allFeatures, 1)
	client.Message(t, m)
	if _, err := server.Next(daemontest.Bounded(t)); !errors.Is(err, osdproto.ErrRequestVersion) {
		t.Fatal("MOSDOp 9 without SERVER_SQUID", err)
	}
	// A reply needs NEW_OSDOPREPLY_ENCODING; maps need OSDENC.
	client, server = publicTrafficSession(t, allFeatures&^(1<<58|1<<13|1<<49))
	v8, err := osdproto.EncodeRequestV8(osdproto.RoutedRequest{PG: osdproto.PG{Pool: 5, Seed: 0x15}, Shard: -1, Request: osdproto.Request{
		ClientInc: 7, MapEpoch: 77, Locator: cephosd.Locator{Pool: 5, Hash: -1}, Object: "o", Hash: 0x15,
		Operations: []osdproto.Operation{{Code: ceph.OSDOpStat}}}}, allFeatures&^(1<<49), 0)
	if err != nil {
		t.Fatal(err)
	}
	v8.Sequence = 1
	client.Message(t, v8)
	in, err := server.Next(daemontest.Bounded(t))
	if err != nil || in.ClientOp == nil || in.ClientOp.Version != 8 || in.ClientOp.OTEL != nil {
		t.Fatal("MOSDOp 8", in, err)
	}
	if err := in.ClientOp.Reply(daemontest.Bounded(t), ClientOpReply{Object: "o"}); !errors.Is(err, ErrPeerFeature) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("reply without NEW_OSDOPREPLY_ENCODING", err)
	}
	if err := server.SendOSDMap(daemontest.Bounded(t), MapShare{FSID: [16]byte{1}}); !errors.Is(err, ErrPeerFeature) {
		t.Fatal("map without OSDENC", err)
	}
}
