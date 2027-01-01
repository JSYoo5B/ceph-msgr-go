package mgr

import (
	"errors"
	"testing"
	"time"

	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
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

// A written command whose session ends has an unknown outcome. The next
// session must not repeat it even if a reply arrives for the old TID.
func TestMgrMonitorCommandInterruptedBySessionLoss(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	o, err := Dial(t.Context(), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(o)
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

func TestMgrMonitorDeliversEveryMessageInOrder(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	d, err := Dial(t.Context(), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	c := f.Next(t)
	h := testMonitor(t, d)
	ctx := daemontest.Bounded(t)
	if err := h.QueryMapVersion(ctx, 7, "fsmap"); err != nil {
		t.Fatal(err)
	}
	if err := h.SendCommand(ctx, 8, []string{"status"}, nil); err != nil {
		t.Fatal(err)
	}
	kv, err := mon.EncodeKVData(cephmon.KVData{Version: 1, Prefix: "mgr/"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := mon.EncodeMonCommandAck(cephmon.MonCommandAck{Result: -cephEACCES, Output: []byte("out")}, 0)
	if err != nil {
		t.Fatal(err)
	}
	ack.Transaction = 8
	log, err := mon.EncodeMonLog(cephmon.LogBatch{Version: 3}, 0)
	if err != nil {
		t.Fatal(err)
	}
	version, err := mon.EncodeMonGetVersionReply(7, 45, 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	version.Transaction = 7
	first, err := mgrproto.EncodeMonMgrDigest([]byte("first"), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := mgrproto.EncodeMonMgrDigest([]byte("second"), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	logAck, err := mon.EncodeLogAck(cephmon.LogAck{Last: 2, HasChannel: true}, 0)
	if err != nil {
		t.Fatal(err)
	}
	config, err := mon.EncodeMonConfig(map[string]string{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	msgs := []message.Message{
		daemontest.MgrMap(2, 4242, false, nil), kv, ack, log,
		{Type: ceph.ServiceMapMessage, Version: 1, CompatVersion: 1, Front: []byte("raw")},
		{Type: 999, Version: 1, CompatVersion: 1, Middle: []byte("middle")},
		first, version, second, logAck, config,
	}
	for _, m := range msgs {
		if err := c.Push(m); err != nil {
			t.Fatal(err)
		}
	}
	for i, m := range msgs {
		got, err := h.Next(ctx)
		if err != nil || got.Type != m.Type || got.Generation != h.Generation() || got.Transaction != m.Transaction || string(got.Front) != string(m.Front) || string(got.Middle) != string(m.Middle) || string(got.Data) != string(m.Data) {
			t.Fatal(i, got, err)
		}
		switch m.Type {
		case ceph.MgrMapMessage:
			if got.MgrMap == nil || got.MgrMap.Role != RoleActive {
				t.Fatal(got)
			}
		case ceph.KVDataMessage:
			if got.KV == nil || got.KV.Prefix != "mgr/" {
				t.Fatal(got)
			}
		case ceph.MonCommandReplyMessage:
			if got.CommandReply == nil || got.CommandReply.Result != -cephEACCES {
				t.Fatal(got)
			}
		case ceph.LogAckMessage:
			if got.LogAck == nil || got.LogAck.Last != 2 {
				t.Fatal(got)
			}
		case ceph.ConfigMessage:
			if got.Config == nil || len(got.Config) != 0 {
				t.Fatal(got)
			}
		case ceph.LogMessage:
			if got.Log == nil || got.Log.Version != 3 {
				t.Fatal(got)
			}
		case ceph.MgrDigestMessage:
			if got.Digest == nil || string(got.Digest.MonStatus) != map[int]string{6: "first", 8: "second"}[i] {
				t.Fatal(got)
			}
		case ceph.MonGetVersionReplyMessage:
			if got.MapVersion == nil || got.MapVersion.Newest != 45 {
				t.Fatal(got)
			}
		}
	}
}
