package osd

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func receivedByMon(t *testing.T, f *daemontest.FakeMon, typ uint16) message.Message {
	t.Helper()
	ctx := daemontest.Bounded(t)
	for {
		f.Mu.Lock()
		for _, m := range f.Received {
			if m.Type == typ {
				f.Mu.Unlock()
				return m
			}
		}
		f.Mu.Unlock()
		select {
		case <-ctx.Done():
			t.Fatalf("missing MON request %d", typ)
		case <-time.After(time.Millisecond):
		}
	}
}

func TestOSDMonitorRequestsAndReplies(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	c := f.Next(t)
	ctx := daemontest.Bounded(t)
	h, err := o.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{h.SendLog(ctx, nil), h.SendLog(ctx, make([]cephmon.LogEntry, 65537)), h.QueryMapVersion(ctx, 3, "mgrmap"), h.SendCommand(ctx, 4, nil, nil), h.SendCommand(ctx, 5, make([]string, 1025), nil)} {
		if !errors.Is(err, cephosd.ErrOSDControlContent) || !errors.Is(err, ceph.ErrDaemonClientContent) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal(err)
		}
	}
	if err := h.QueryMapVersion(ctx, 7, "osdmap"); err != nil {
		t.Fatal(err)
	}
	if err := h.SendCommand(ctx, 8, []string{"status"}, []byte("in")); err != nil {
		t.Fatal(err)
	}
	q := receivedByMon(t, f, ceph.MonGetVersionMessage)
	if v, err := mon.DecodeMonGetVersion(q, 0); err != nil || q.Transaction != 7 || v.Handle != 7 || v.What != "osdmap" {
		t.Fatal(q, v, err)
	}
	cmd := receivedByMon(t, f, ceph.MonCommandMessage)
	if v, err := mon.DecodeMonCommandRequest(cmd, 0); err != nil || cmd.Transaction != 8 || v.FSID != f.Fsid || len(v.Command) != 1 || v.Command[0] != "status" || string(v.Input) != "in" {
		t.Fatal(cmd, v, err)
	}
	ack, err := mon.EncodeMonCommandAck(cephmon.MonCommandAck{Result: -13, Status: "denied", Output: []byte("out")}, 0)
	if err != nil {
		t.Fatal(err)
	}
	ack.Transaction = 99
	if err := c.Push(ack); err != nil {
		t.Fatal(err)
	}
	reply, err := mon.EncodeMonGetVersionReply(7, 45, 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	reply.Transaction = 7
	if err := c.Push(reply); err != nil {
		t.Fatal(err)
	}
	if r, err := h.Next(ctx); err != nil || r.Transaction != 99 || r.CommandReply == nil || *r.CommandReply != (cephmon.MonCommandReply{Result: -13, Status: "denied"}) || string(r.Data) != "out" {
		t.Fatal(r, err)
	}
	if r, err := h.Next(ctx); err != nil || r.Transaction != 7 || r.MapVersion == nil || *r.MapVersion != (cephmon.MapVersion{Newest: 45, Oldest: 2}) {
		t.Fatal(r, err)
	}
	entry := cephmon.LogEntry{NameType: ceph.EntityTypeOSD, NameID: "3", Sequence: 2, Message: "ready"}
	if err := h.SendLog(ctx, []cephmon.LogEntry{entry}); err != nil {
		t.Fatal(err)
	}
	batch, err := mon.DecodeMonLog(receivedByMon(t, f, ceph.LogMessage), 0)
	if err != nil || batch.FSID != f.Fsid || len(batch.Entries) != 1 || batch.Entries[0].Message != entry.Message || batch.Entries[0].Sequence != 2 {
		t.Fatal(batch, err)
	}
	logAck, err := mon.EncodeLogAck(cephmon.LogAck{Last: 2, HasChannel: true}, 0)
	if err != nil {
		t.Fatal(err)
	}
	config, err := mon.EncodeMonConfig(map[string]string{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range []message.Message{logAck, config} {
		if err := c.Push(msg); err != nil {
			t.Fatal(err)
		}
	}
	if r, err := h.Next(ctx); err != nil || r.LogAck == nil || r.LogAck.Last != 2 {
		t.Fatal(r, err)
	}
	if r, err := h.Next(ctx); err != nil || r.Config == nil || len(r.Config) != 0 {
		t.Fatal(r, err)
	}
	reply.Transaction = 6
	if err := c.Push(reply); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Next(ctx); !errors.Is(err, message.ErrFrame) {
		t.Fatal("wrong handle", err)
	}
}

func TestOSDMonitorRejectsInvertedMapVersion(t *testing.T) {
	reply, err := mon.EncodeMonGetVersionReply(6, 4, 5, 0)
	if err != nil {
		t.Fatal(err)
	}
	reply.Transaction = 6
	if _, err := decodeOSDControl(reply, uint8(ceph.EntityTypeMon), 1, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal(err)
	}
	if raw, err := decodeOSDControl(reply, uint8(ceph.EntityTypeMgr), 1, 0); err != nil || raw.MapVersion != nil || raw.Transaction != 6 {
		t.Fatal(raw, err)
	}
}

// A written command whose session ends has an unknown outcome. The next
// session must not repeat it even if a reply arrives for the old TID.
func TestOSDMonitorCommandInterruptedBySessionLoss(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	first := f.Next(t)
	ctx := daemontest.Bounded(t)
	old, err := o.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.SendCommand(ctx, 5, []string{"{}"}, nil); err != nil {
		t.Fatal(err)
	}
	receivedByMon(t, f, ceph.MonCommandMessage)
	_ = first.Conn.Close()
	second := f.Next(t)
	if _, err := old.Next(ctx); !errors.Is(err, ErrMonitorExpired) {
		t.Fatal("reply wait on the lost session", err)
	}
	if err := old.QueryMapVersion(ctx, 9, "monmap"); !errors.Is(err, ErrMonitorExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("expired send", err)
	}
	current, err := o.Monitor(ctx)
	if err != nil || current.Generation() != 2 {
		t.Fatal(current, err)
	}
	// A late answer under the old TID reaches the new handle as sent.
	reply, err := mon.EncodeMonCommandAck(cephmon.MonCommandAck{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	reply.Transaction = 5
	if err := second.Push(reply); err != nil {
		t.Fatal(err)
	}
	if r, err := current.Next(ctx); err != nil || r.Transaction != 5 || r.Generation != 2 {
		t.Fatal(r, err)
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	sent := 0
	for _, m := range f.Received {
		if m.Type == ceph.MonCommandMessage {
			sent++
		}
	}
	if sent != 1 {
		t.Fatal("commands received", sent)
	}
}

// A completed write without an acknowledgement leaves commit unknown.
// Use a version query as a barrier on the replacement session.
func TestOSDMonitorLogUnacknowledgedAfterSessionLoss(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	first := f.Next(t)
	ctx := daemontest.Bounded(t)
	old, err := o.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.SendLog(ctx, []cephmon.LogEntry{{Sequence: 1, Message: "uncertain"}}); err != nil {
		t.Fatal(err)
	}
	receivedByMon(t, f, ceph.LogMessage)
	_ = first.Conn.Close()
	f.Next(t)
	if _, err := old.Next(ctx); !errors.Is(err, ErrMonitorExpired) {
		t.Fatal(err)
	}
	current, err := o.Monitor(ctx)
	if err != nil || current.Generation() != 2 {
		t.Fatal(current, err)
	}
	if err := current.QueryMapVersion(ctx, 1, "monmap"); err != nil {
		t.Fatal(err)
	}
	receivedByMon(t, f, ceph.MonGetVersionMessage)
	f.Mu.Lock()
	defer f.Mu.Unlock()
	count := 0
	for _, m := range f.Received {
		if m.Type == ceph.LogMessage {
			count++
		}
	}
	if count != 1 {
		t.Fatal("log sends", count)
	}
}

func sendMonitorRequest[T any](t *testing.T, ctx context.Context, input T, send func(context.Context, T) error, encode func(T, uint32) (message.Message, error)) message.Message {
	t.Helper()
	want, err := encode(input, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := send(ctx, input); err != nil {
		t.Fatalf("send %T: %v", input, err)
	}
	return want
}

func TestOSDMonitorSendsControlRequestsInOrder(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	ctx := daemontest.Bounded(t)
	m, err := o.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	items := []cephmon.SubscribeItem{{What: "osdmap"}}
	subscribe, err := mon.SubscribeItems(items, "", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Subscribe(ctx, items); err != nil {
		t.Fatal(err)
	}
	if err := m.GetOSDMaps(ctx, osdclient.MapRequest{FullFirst: 1, FullLast: 3, IncrementalFirst: 4, IncrementalLast: 6}); err != nil {
		t.Fatal(err)
	}
	want := []message.Message{
		subscribe, mon.GetOSDMaps(1, 3, 4, 6),
		sendMonitorRequest(t, ctx, cephosd.OSDAlive{Want: 4}, m.SendAlive, osdproto.EncodeOSDAlive),
		sendMonitorRequest(t, ctx, cephosd.OSDFailure{FSID: f.Fsid, TargetOSD: 3, TargetAddrs: testOSDPublic, Epoch: 41}, m.SendFailure, osdproto.EncodeOSDFailure),
		sendMonitorRequest(t, ctx, cephosd.OSDMarkMeDead{FSID: f.Fsid, TargetOSD: 3, Epoch: 4}, m.SendMarkMeDead, osdproto.EncodeOSDMarkMeDead),
		sendMonitorRequest(t, ctx, cephosd.OSDBeacon{ReportInterval: 5}, m.SendBeacon, osdproto.EncodeOSDBeacon),
		sendMonitorRequest(t, ctx, cephosd.OSDPGCreated{PaxosVersion: 1}, m.SendPGCreated, osdproto.EncodeOSDPGCreated),
		sendMonitorRequest(t, ctx, cephosd.OSDPGReadyToMerge{Ready: true}, m.SendPGReadyToMerge, osdproto.EncodeOSDPGReadyToMerge),
		sendMonitorRequest(t, ctx, cephosd.MonGetPurgedSnaps{Start: 1, Last: 5}, m.GetPurgedSnaps, osdproto.EncodeMonGetPurgedSnaps),
	}
	receivedByMon(t, f, want[len(want)-1].Type)
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if len(f.Received) < len(want) {
		t.Fatal("missing requests", len(f.Received))
	}
	// Exclude the automatic monmap subscription made during bootstrap.
	for i, got := range f.Received[len(f.Received)-len(want):] {
		w := want[i]
		if got.Type != w.Type || got.Version != w.Version || got.CompatVersion != w.CompatVersion || !bytes.Equal(got.Front, w.Front) {
			t.Errorf("request %d: got %d v%d/%d %x, want %d v%d/%d %x", i, got.Type, got.Version, got.CompatVersion, got.Front, w.Type, w.Version, w.CompatVersion, w.Front)
		}
	}
}
