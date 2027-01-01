package mgr

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic checks of the MGR daemon messages on a presence.Peer: typed delivery,
// per-connection counter declarations, Configure and the reply handles. The
// peers are this repository's test peers; the native vectors these tests
// replay come from internal/proto/mgr/testdata (native codec evidence, not live
// interoperability).

func nativeFront(t *testing.T, name string) []byte {
	t.Helper()
	var proof struct {
		Fixtures map[string]struct {
			Front string `json:"front_hex"`
		} `json:"fixtures"`
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "internal", "proto", "mgr", "testdata", "mgr-messages-native-provenance.json"))
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native vectors", err)
	}
	front, err := hex.DecodeString(proof.Fixtures[name].Front)
	if err != nil || len(front) == 0 {
		t.Fatal("native vector", name, err)
	}
	return front
}

func acceptPeer(t *testing.T, f *listenerFixture, c daemontest.OSDPeerConfig) (*daemontest.OSDPeer, *presence.Peer) {
	t.Helper()
	o, err := f.osd(t, c)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p, err := f.listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close(); _ = o.Conn.Close() })
	return o, p
}

func nextMessage(t *testing.T, p *presence.Peer) presence.InboundMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m, err := p.Next(ctx)
	if err != nil {
		t.Fatal("peer message", err, p.Err())
	}
	return m
}

func TestMgrPeerDeliversDecodedOSDMessagesAndConfigures(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Osd: 2})
	o.Message(t, message.Message{Sequence: 1, Type: ceph.MgrOpenMessage, Version: 3, CompatVersion: 1, Front: nativeFront(t, "open-osd")})
	m := nextMessage(t, p)
	if m.Open == nil || m.Open.DaemonName != "0" || m.Open.ServiceDaemon || m.Report != nil || len(m.Front) == 0 {
		t.Fatalf("open %+v", m)
	}
	if err := p.Configure(context.Background(), cephmgr.MgrConfigureData{StatsPeriod: 5, StatsThreshold: 2}); err != nil {
		t.Fatal(err)
	}
	if c := o.Next(t); c.Type != ceph.MgrConfigureMessage || c.Version != 4 || !bytes.Equal(c.Front, nativeFront(t, "configure-plain")) {
		t.Fatal("configure on the wire", c)
	}
	for seq, name := range []string{"report-declare", "report-second"} {
		o.Message(t, message.Message{Sequence: uint64(seq + 2), Type: ceph.MgrReportMessage, Version: 9, CompatVersion: 1, Front: nativeFront(t, name)})
	}
	first, second := nextMessage(t, p), nextMessage(t, p)
	if first.Report == nil || len(first.Report.Counters) != 2 || first.Report.Counters[1].AvgCount2 != 23 ||
		second.Report == nil || len(second.Report.Counters) != 2 || second.Report.Counters[0].Path != "c" || second.Report.Counters[0].Value != 31 ||
		second.Report.Counters[1].Path != "z" || second.Report.Counters[1].Value != 41 {
		t.Fatalf("reports %+v %+v", first.Report, second.Report)
	}
	o.Message(t, message.Message{Sequence: 4, Type: ceph.PGStatsMessage, Version: 2, CompatVersion: 1, Front: nativeFront(t, "pgstats-acceptor")})
	if m := nextMessage(t, p); m.PGStats == nil || len(m.PGStats.PGs) != 2 || m.PGStats.Epoch != 77 || m.PGStats.OSD.UpFrom != 12 {
		t.Fatalf("PG statistics %+v", m.PGStats)
	}
}

// TestMgrPeerReportWithoutItsDeclarationsEndsTheSession sends, on a fresh
// connection, a report that relies on declarations of an earlier one: the
// connection ends with the counter-schema cause after the messages before it.
func TestMgrPeerReportWithoutItsDeclarationsEndsTheSession(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Osd: 2})
	o.Send(t, 1, rawOnlyType, []byte("before"))
	o.Message(t, message.Message{Sequence: 2, Type: ceph.MgrReportMessage, Version: 9, CompatVersion: 1, Front: nativeFront(t, "report-second")})
	if m := nextMessage(t, p); string(m.Front) != "before" {
		t.Fatal("accepted message before the failure", m)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := p.Next(ctx); !errors.Is(err, cephmgr.ErrMgrCounterSchema) {
		t.Fatal("cause", err)
	}
	if err := p.Configure(context.Background(), cephmgr.MgrConfigureData{StatsPeriod: 1}); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("Configure after the terminal cause", err)
	}
}

// TestMgrPeerCounterDeclarationsPastTheBoundEndTheSession sends reports
// that each declare and withdraw one long counter path: withdrawn types stay
// retained, so the ninth report would take the connection's path bytes past
// mgr.MaxMgrCounterSchemaPathBytes. The eight before it are delivered; the
// ninth ends the session with messenger.ErrLimitExceeded, and nothing is sent after.
func TestMgrPeerCounterDeclarationsPastTheBoundEndTheSession(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Osd: 2})
	str := func(v string) []byte { return append(binary.LittleEndian.AppendUint32(nil, uint32(len(v))), v...) }
	one := binary.LittleEndian.AppendUint32(nil, 1)
	const length = 512<<10 - 4<<10
	report := func(seq uint64, letter string) message.Message {
		path := strings.Repeat(letter, length)
		body := slices.Concat(str(path), str("d"), str("n"), []byte{2, 5, 0})
		declaration := append(binary.LittleEndian.AppendUint32([]byte{3, 1}, uint32(len(body))), body...)
		front := slices.Concat(str("0"), one, declaration, str(string([]byte{1, 1, 0, 0, 0, 0})), one, str(path),
			str(""), []byte{0}, make([]byte, 12), []byte{0, 0})
		return message.Message{Sequence: seq, Type: ceph.MgrReportMessage, Version: 9, CompatVersion: 1, Front: front}
	}
	if 8*length > mgrproto.MaxMgrCounterSchemaPathBytes || 9*length <= mgrproto.MaxMgrCounterSchemaPathBytes {
		t.Fatal("the path length does not straddle the bound")
	}
	for i, letter := range strings.Split("abcdefgh", "") {
		o.Message(t, report(uint64(i+1), letter))
		if m := nextMessage(t, p); m.Report == nil || len(m.Report.Counters) != 0 {
			t.Fatalf("report %d within the bound %+v", i, m.Report)
		}
	}
	o.Message(t, report(9, "i"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := p.Next(ctx); !errors.Is(err, messenger.ErrLimitExceeded) || !errors.Is(err, cephmgr.ErrMgrCounterSchemaLimit) {
		t.Fatal("cause", err)
	}
	if err := p.Configure(context.Background(), cephmgr.MgrConfigureData{StatsPeriod: 1}); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("Configure after the terminal cause", err)
	}
}

func commandMessage(seq, tid uint64, family uint16, input []byte) message.Message {
	front := make([]byte, 16)
	front = binary.LittleEndian.AppendUint32(front, 1)
	front = binary.LittleEndian.AppendUint32(front, 2)
	front = append(front, "{}"...)
	return message.Message{Sequence: seq, Transaction: tid, Type: family, Version: 1, CompatVersion: 1, Front: front, Data: input}
}

// A message of exactly MaxFrameSize, raw or decoded (counted twice), is
// delivered under the default MaxBufferedBytes when nothing else is
// undelivered, rather than overflowing that bound on its own.
func TestMgrPeerDeliversAMaximumFrameIntoAnEmptyQueue(t *testing.T) {
	const frame = 64 << 10
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, MaxFrameSize: frame})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Client: true, GlobalID: 9002})
	raw := message.Message{Sequence: 1, Type: rawOnlyType, Version: 1, CompatVersion: 1, Front: bytes.Repeat([]byte{1}, frame-41)}
	command := commandMessage(2, 5, ceph.MgrCommandMessage, nil)
	command.Data = bytes.Repeat([]byte{2}, frame-41-len(command.Front))
	for _, m := range []message.Message{raw, command} {
		if m.FrameSize() != frame {
			t.Fatalf("frame size %d", m.FrameSize())
		}
	}
	o.Message(t, raw)
	if m := nextMessage(t, p); len(m.Front) != frame-41 {
		t.Fatalf("raw message of %d bytes", len(m.Front))
	}
	o.Message(t, command)
	if m := nextMessage(t, p); m.Command == nil || len(m.Command.Input) != len(command.Data) {
		t.Fatalf("decoded command %+v", m.Command)
	}
}

func TestMgrPeerCommandRepliesAreBoundToFamilyTIDAndConnection(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Client: true, GlobalID: 9001})
	if id := p.Identity(); id.Entity != "client.test" || id.PeerID != 9001 || id.GlobalID != 9001 {
		t.Fatalf("client identity %+v", id)
	}
	input := []byte{0, 1, 0xfe, 0xff}
	o.Message(t, commandMessage(1, 5, ceph.MgrCommandMessage, input))
	o.Message(t, commandMessage(2, 6, ceph.TellCommandMessage, nil))
	mgr, tell := nextMessage(t, p).Command, nextMessage(t, p).Command
	if mgr == nil || mgr.Family != presence.MgrCommandFamily || mgr.Transaction != 5 || !bytes.Equal(mgr.Input, input) || mgr.Generation != p.Identity().Generation ||
		tell == nil || tell.Family != presence.TellCommandFamily || tell.Transaction != 6 {
		t.Fatalf("commands %+v %+v", mgr, tell)
	}
	// A canceled reply sends nothing and keeps the handle.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mgr.Reply(canceled, -cephEINVAL, "x", nil); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("canceled reply", err)
	}
	if err := mgr.Reply(context.Background(), -cephEINVAL, "bad input", []byte{9, 8}); err != nil {
		t.Fatal(err)
	}
	if r := o.Next(t); r.Type != ceph.MgrCommandReplyMessage || r.Transaction != 5 || !bytes.Equal(r.Data, []byte{9, 8}) {
		t.Fatal("MMgrCommandReply on the wire", r)
	} else if decoded, err := command.CommandReply(r, 1<<20); err != nil || decoded.Code != -cephEINVAL || decoded.Message != "bad input" {
		t.Fatal("reply content", decoded.Code, decoded.Message, err)
	}
	if err := mgr.Reply(context.Background(), 0, "", nil); !errors.Is(err, presence.ErrReplyDuplicate) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("second reply", err)
	}
	// Two racing answers through one handle: exactly one is sent.
	results := make(chan error, 2)
	var start sync.WaitGroup
	start.Add(1)
	for i := 0; i < 2; i++ {
		go func() { start.Wait(); results <- tell.Reply(context.Background(), -cephENODATA, "gone", nil) }()
	}
	start.Done()
	a, b := <-results, <-results
	if (a == nil) == (b == nil) || !errors.Is(errors.Join(a, b), presence.ErrReplyDuplicate) {
		t.Fatal("racing replies", a, b)
	}
	if r := o.Next(t); r.Type != ceph.TellCommandReplyMessage || r.Transaction != 6 {
		t.Fatal("MCommandReply on the wire", r)
	}
	// A command whose connection ended: its handle is expired, also after
	// the same client reconnects and resends the same TID.
	o.Message(t, commandMessage(3, 7, ceph.MgrCommandMessage, nil))
	held := nextMessage(t, p).Command
	_ = p.Close()
	o2, p2 := acceptPeer(t, f, daemontest.OSDPeerConfig{Client: true, GlobalID: 9001})
	o2.Message(t, commandMessage(1, 7, ceph.MgrCommandMessage, nil))
	resent := nextMessage(t, p2).Command
	if err := held.Reply(context.Background(), 0, "late", nil); !errors.Is(err, presence.ErrReplyExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("reply on an ended connection", err)
	}
	if resent.Transaction != 7 || resent.Generation == held.Generation {
		t.Fatal("resent command", resent, held)
	}
	if err := resent.Reply(context.Background(), 0, "ok", nil); err != nil {
		t.Fatal(err)
	}
	if r := o2.Next(t); r.Transaction != 7 || r.Type != ceph.MgrCommandReplyMessage {
		t.Fatal("reply on the replacement connection", r)
	}
}

// TestMgrPeerCommandReplyIgnoresEditedMetadata edits the exported family
// and TID of a received command and of a copy sharing its handle: the
// reply still goes out in the received family with the received TID, once.
func TestMgrPeerCommandReplyIgnoresEditedMetadata(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Client: true, GlobalID: 9003})
	o.Message(t, commandMessage(1, 3, ceph.MgrCommandMessage, nil))
	received := nextMessage(t, p).Command
	copied := *received
	copied.Family, copied.Transaction = presence.TellCommandFamily, 4
	received.Family, received.Transaction = presence.TellCommandFamily, 5
	refused, stop := context.WithCancel(t.Context())
	stop()
	if err := received.Reply(refused, 0, "ok", nil); !errors.Is(err, context.Canceled) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("canceled reply", err)
	}
	if err := copied.Reply(context.Background(), 0, "ok", nil); err != nil {
		t.Fatal(err)
	}
	if r := o.Next(t); r.Type != ceph.MgrCommandReplyMessage || r.Transaction != 3 {
		t.Fatal("reply correlation followed edited fields", r.Type, r.Transaction)
	}
	if err := received.Reply(context.Background(), 0, "again", nil); !errors.Is(err, presence.ErrReplyDuplicate) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("the original shares the copy's spent handle", err)
	}
}

// TestMgrPeerCommandReplyCountsTheMessageHeader answers a command of each
// family with a reply whose segments fit MaxFrameSize but which, with the
// 41-byte message header, is one byte over it: the reply must be refused
// with messenger.ErrLimitExceeded and messenger.ErrNotSent before anything is written, leaving
// the handle open and the session live, and a reply at exactly the limit
// is then the next message the client receives.
func TestMgrPeerCommandReplyCountsTheMessageHeader(t *testing.T) {
	const limit = 4096
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, MaxFrameSize: limit})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Client: true, GlobalID: 9004})
	status := "permission denied"
	fits := limit - 41 - 8 - len(status)
	for i, family := range []uint16{ceph.MgrCommandMessage, ceph.TellCommandMessage} {
		tid := uint64(20 + i)
		o.Message(t, commandMessage(uint64(1+i), tid, family, nil))
		c := nextMessage(t, p).Command
		if c == nil {
			t.Fatal("command", family)
		}
		err := c.Reply(context.Background(), -cephEACCES, status, make([]byte, fits+1))
		if !errors.Is(err, messenger.ErrLimitExceeded) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatalf("family %#x: reply one byte over the %d-byte limit: %v", family, limit, err)
		}
		if p.Err() != nil {
			t.Fatalf("family %#x: session %v after the refused reply", family, p.Err())
		}
		if err := c.Reply(context.Background(), -cephEACCES, status, make([]byte, fits)); err != nil {
			t.Fatalf("family %#x: reply at the limit: %v", family, err)
		}
		r := o.Next(t)
		if r.Transaction != tid || len(r.Data) != fits || r.FrameSize() != limit {
			t.Fatalf("family %#x: client received TID %d, %d data bytes, frame %d; want the %d-byte reply at the limit", family, r.Transaction, len(r.Data), r.FrameSize(), limit)
		}
	}
}

func TestMgrPeerCloseAcknowledgementEchoesOnce(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Client: true, GlobalID: 9002})
	front := nativeFront(t, "close")
	o.Message(t, message.Message{Sequence: 1, Type: ceph.MgrCloseMessage, Version: 1, CompatVersion: 1, Front: front})
	c := nextMessage(t, p).Close
	if c == nil || c.DaemonName != "d1" || c.ServiceName != "ceph-msgr" {
		t.Fatalf("close %+v", c)
	}
	if err := c.Acknowledge(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e := o.Next(t); e.Type != ceph.MgrCloseMessage || e.Version != 1 || e.CompatVersion != 1 || !bytes.Equal(e.Front, front) {
		t.Fatal("echo on the wire", e)
	}
	if err := c.Acknowledge(context.Background()); !errors.Is(err, presence.ErrReplyDuplicate) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("second acknowledgement", err)
	}
}

func TestMgrListenerBindsClientIdentToItsGlobalID(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	if _, err := f.osd(t, daemontest.OSDPeerConfig{Client: true, GlobalID: 9003, IdentWrongID: true}); err == nil {
		t.Fatal("a client naming another global ID was admitted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := f.listener.WaitRefusal(ctx, 0)
	if err != nil || !r.Refused || r.Entity != "client.test" || r.Stage != "session identification" {
		t.Fatal("refusal", r, err)
	}
}

func TestMgrPeerMalformedDaemonMessageEndsTheSession(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Osd: 2})
	front := nativeFront(t, "open-osd")
	o.Message(t, message.Message{Sequence: 1, Type: ceph.MgrOpenMessage, Version: 3, CompatVersion: 1, Front: front[:len(front)-1]})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := p.Next(ctx); !errors.Is(err, message.ErrFrame) {
		t.Fatal("cause", err)
	}
}

// Mix the stock Umbrella pg_stat_t with the reference MPGStats envelope.
// A later report must still reach the consumer on this connection.
func TestUmbrellaPGStatsPreservePeer(t *testing.T) {
	var proof struct{ Fixtures map[string]string }
	raw, err := os.ReadFile("../../internal/proto/osd/testdata/umbrella/osd-versions-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	stat, err := hex.DecodeString(proof.Fixtures["stats"])
	if err != nil {
		t.Fatal(err)
	}
	d := wire.NewDecoder(nativeFront(t, "pgstats-acceptor"))
	s := cephmgr.PGStatsData{PaxosVersion: codec.DecodePaxos(d), Epoch: 77}
	copy(s.FSID[:], d.Raw(16))
	s.OSDStat = codec.RawStructure(d, 14)
	s.PGs = []cephmgr.RawPGStat{{Stat: stat}}
	msg, err := mgrproto.EncodePGStatsRaw(s, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	o, p := acceptPeer(t, f, daemontest.OSDPeerConfig{Osd: 2})
	msg.Sequence = 1
	o.Message(t, msg)
	if stats := nextMessage(t, p).PGStats; stats == nil || len(stats.PGs) != 1 || stats.PGs[0].Stat.StructVersion != 31 || stats.PGs[0].Stat.ReportedEpoch != 31 {
		t.Fatalf("PG statistics %+v", stats)
	}
	o.Message(t, message.Message{Sequence: 2, Type: ceph.MgrReportMessage, Version: 9, CompatVersion: 1, Front: nativeFront(t, "report-declare")})
	if report := nextMessage(t, p).Report; report == nil || len(report.Counters) != 2 {
		t.Fatalf("report %+v", report)
	}
}
