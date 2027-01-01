package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// nativeOpReceipt is the owned-pool oracle's mode nativeop
// (tools/osd_pool_mode_nativeop_oracle.py): one native write op, flagged
// read or rados CLI call on one owned object, between two native snapshots.
type nativeOpReceipt struct {
	NativeOp struct {
		Action    string `json:"action"`
		Aggregate *int32 `json:"aggregate"`
		Calls     []struct {
			Index int   `json:"index"`
			Prval int32 `json:"prval"`
		} `json:"calls"`
		OperateCalls int `json:"operate_calls"`
		Read         *struct {
			Aggregate int32  `json:"aggregate"`
			Data      []byte `json:"data"`
		} `json:"read"`
		Tool *struct {
			Tool   string `json:"tool"`
			Exit   int    `json:"exit"`
			Code   *int32 `json:"code"`
			Stderr string `json:"stderr"`
		} `json:"tool"`
		Before nativeXattrSnapshot `json:"before"`
		After  nativeXattrSnapshot `json:"after"`
	} `json:"native_op"`
}

// ecOp is one operation in both forms: the Go operation and the native
// write-op action of mode nativeop that sends the same operation.
type ecOp struct {
	op     osd.Operation
	native map[string]any
	// echo is the opcode the OSD echoes when it differs from the one sent:
	// a ZERO that reaches the object's end is executed, and echoed, as a
	// TRUNCATE (pinned PrimaryLogPG::do_osd_ops, "munge ZERO -> TRUNCATE").
	echo osd.Opcode
}

func ecWriteFull(data []byte) ecOp {
	return ecOp{op: osd.Operation{Code: osd.WriteFull, Length: uint64(len(data)), Data: data}, native: map[string]any{"op": "writefull", "data": b64(data)}}
}

func ecWrite(offset uint64, data []byte) ecOp {
	return ecOp{op: osd.Operation{Code: osd.Write, Offset: offset, Length: uint64(len(data)), Data: data}, native: map[string]any{"op": "write", "offset": offset, "data": b64(data)}}
}

func ecAppend(data []byte) ecOp {
	return ecOp{op: osd.Operation{Code: osd.Append, Length: uint64(len(data)), Data: data}, native: map[string]any{"op": "append", "data": b64(data)}}
}

func ecZero(offset, length uint64) ecOp {
	return ecOp{op: osd.Operation{Code: osd.Zero, Offset: offset, Length: length}, native: map[string]any{"op": "zero", "offset": offset, "length": length}}
}

func ecTruncate(offset uint64) ecOp {
	return ecOp{op: osd.Operation{Code: osd.Truncate, Offset: offset}, native: map[string]any{"op": "truncate", "offset": offset}}
}

func ecSetXattr(name string, value []byte) ecOp {
	return ecOp{op: osd.Operation{Code: osd.SetXattr, Xattr: osd.XattrInput{Name: name}, Data: value},
		native: map[string]any{"op": "setxattr", "name": b64([]byte(name)), "value": b64(value)}}
}

func ecDelete() ecOp {
	return ecOp{op: osd.Operation{Code: osd.Delete}, native: map[string]any{"op": "delete"}}
}

func ecOmapSet(key string, value []byte) ecOp {
	return ecOp{op: osd.Operation{Code: osd.SetOmapValues, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{{Key: key, Value: value}}}},
		native: map[string]any{"op": "set", "entries": []map[string]string{{"key": b64([]byte(key)), "value": b64(value)}}}}
}

func ecOmapRemove(key string) ecOp {
	return ecOp{op: osd.Operation{Code: osd.RemoveOmapKeys, Omap: cephosd.OmapInput{Keys: []string{key}}},
		native: map[string]any{"op": "remove", "keys": []string{b64([]byte(key))}}}
}

func ecOmapClear() ecOp {
	return ecOp{op: osd.Operation{Code: osd.ClearOmap}, native: map[string]any{"op": "clear"}}
}

func ecOmapRemoveRange(begin, end string) ecOp {
	return ecOp{op: osd.Operation{Code: osd.RemoveOmapKeyRange, Omap: cephosd.OmapInput{RangeBegin: begin, RangeEnd: end}},
		native: map[string]any{"op": "rmrange", "begin": b64([]byte(begin)), "end": b64([]byte(end))}}
}

// ecOmapHeader has no native form in a C write op: mode nativeop sets the
// header with the rados CLI (nativeOmapHeader).
func ecOmapHeader(header string) ecOp {
	return ecOp{op: osd.Operation{Code: osd.SetOmapHeader, Omap: cephosd.OmapInput{Header: []byte(header)}}}
}

// ecCallWrite is a write-mode CALL without input.
func ecCallWrite(class, method string) ecOp {
	return ecOp{op: osd.Operation{Code: osd.Call, Class: osd.ClassInput{Class: class, Method: method, Mode: osd.CallWrite, MaxOutputBytes: 64}},
		native: map[string]any{"op": "call", "class": class, "method": method, "input": ""}}
}

// nativeOpWrite runs the operations as one native write op on the object of
// the owned pool in slot 1.
func nativeOpWrite(t *testing.T, ctx context.Context, object string, ops []ecOp) nativeOpReceipt {
	t.Helper()
	actions := make([]map[string]any, len(ops))
	for i, op := range ops {
		actions[i] = op.native
	}
	var r nativeOpReceipt
	nativePoolResult(t, ctx, "nativeop", map[string]any{"action": "write", "slot": 1, "object": object, "operations": actions}, &r)
	if r.NativeOp.Action != "write" || r.NativeOp.Aggregate == nil || r.NativeOp.OperateCalls != 1 {
		t.Fatal("native write-op receipt is incomplete", object)
	}
	return r
}

// nativeOmapHeader sets the OMAP header of one object of the owned pool in
// slot 1 with the pinned rados CLI and requires its success.
func nativeOmapHeader(t *testing.T, ctx context.Context, object, header string) {
	t.Helper()
	var n nativeOpReceipt
	nativePoolResult(t, ctx, "nativeop", map[string]any{"action": "tool", "slot": 1, "object": object, "tool": "setomapheader", "value": header}, &n)
	if n.NativeOp.Tool == nil || n.NativeOp.Tool.Exit != 0 {
		t.Fatalf("native rados setomapheader of %s: %+v", object, n.NativeOp.Tool)
	}
}

// ecHead is the complete state of one object: bytes, xattrs, OMAP entries and
// OMAP header.
type ecHead struct {
	data        []byte
	attrs, omap map[string][]byte
	header      []byte
}

// judgeECHead compares a native observation (poolOmapState) with want.
func judgeECHead(t *testing.T, state omapWriteState, want ecHead) error {
	t.Helper()
	if state.Code != 0 {
		return fmt.Errorf("the object is absent (%d)", state.Code)
	}
	page := omapPage(t, state)
	if !bytes.Equal(state.Data, want.data) || !sameXattrMaps(callXattrs(state), want.attrs) || !equalOmapModel(page, want.omap) || !bytes.Equal(*state.Header, want.header) {
		return fmt.Errorf("%d bytes, xattrs %q, OMAP %q, header %q; want %d bytes, xattrs %q, OMAP %q, header %q",
			len(state.Data), callXattrs(state), page, *state.Header, len(want.data), want.attrs, want.omap, want.header)
	}
	return nil
}

func checkECHead(t *testing.T, who string, state omapWriteState, want ecHead) {
	t.Helper()
	if err := judgeECHead(t, state, want); err != nil {
		t.Fatalf("%s: %v", who, err)
	}
}

// judgeAcceptedVector checks a Go reply to a write vector that the pool
// executes: a committed 0 under its own submission, with every operation
// echoed in order, result 0 and no output.
func judgeAcceptedVector(ops []ecOp, reply osd.Reply, err error) error {
	if err != nil || reply.Code != 0 {
		return fmt.Errorf("aggregate %d (error %v), want 0", reply.Code, err)
	}
	if reply.Transaction == 0 || reply.Submission.Transaction != reply.Transaction || reply.Flags&cephosd.FlagOnDisk == 0 {
		return fmt.Errorf("the answer is not a commit of its own submission: flags %#x, %+v", reply.Flags, reply.Submission)
	}
	if len(reply.Operations) != len(ops) {
		return fmt.Errorf("%d operations echoed, sent %d", len(reply.Operations), len(ops))
	}
	for i, got := range reply.Operations {
		if got.Code != ops[i].op.Code || got.Result != 0 || len(got.Data) != 0 {
			return fmt.Errorf("operation %d: opcode %#x result %d with %d output bytes, want opcode %#x result 0 and no output", i, got.Code, got.Result, len(got.Data), ops[i].op.Code)
		}
	}
	return nil
}

// sameNativeHead reports two native snapshots of one object that agree in
// presence, bytes, user version, mtime and xattrs.
func sameNativeHead(a, b nativeXattrSnapshot) bool {
	return a.Code == b.Code && a.Version == b.Version && a.Seconds == b.Seconds && a.Nanos == b.Nanos && bytes.Equal(a.Data, b.Data) &&
		sameXattrMaps(rcNativeAttrs(a.Attributes), rcNativeAttrs(b.Attributes))
}

// judgeRefusedVector checks a Go reply to a vector the pool refuses at
// operation failing with code: a signed server answer with that aggregate,
// every operation echoed in order, the failing one with the code, the others
// with result 0, and no output (pinned PrimaryLogPG::do_osd_ops stops at the
// first failing operation and records its result on it).
func judgeRefusedVector(ops []ecOp, failing int, code int32, reply osd.Reply, err error) error {
	var server *osd.Error
	var unknown *messenger.OutcomeUnknownError
	if errors.As(err, &unknown) {
		return fmt.Errorf("the outcome is unknown, not a signed refusal: %v", err)
	}
	if !errors.As(err, &server) || server.Code != code || reply.Code != code {
		return fmt.Errorf("aggregate %d (error %v), want the server's %d", reply.Code, err, code)
	}
	if reply.Transaction == 0 || reply.Submission.Transaction != reply.Transaction {
		return fmt.Errorf("the refusal carries no submission of its own: %+v", reply.Submission)
	}
	if len(reply.Operations) != len(ops) {
		return fmt.Errorf("%d operations echoed, sent %d", len(reply.Operations), len(ops))
	}
	for i, got := range reply.Operations {
		want := int32(0)
		if i == failing {
			want = code
		}
		echo := ops[i].op.Code
		if ops[i].echo != 0 {
			echo = ops[i].echo
		}
		if got.Code != echo || got.Result != want || len(got.Data) != 0 {
			return fmt.Errorf("operation %d: opcode %#x result %d with %d output bytes, want opcode %#x result %d and no output", i, got.Code, got.Result, len(got.Data), echo, want)
		}
	}
	return nil
}

func ecRequest(route osdFixtureOracle, seconds uint32, ops []ecOp) osd.Request {
	list := make([]osd.Operation, len(ops))
	for i, op := range ops {
		list[i] = op.op
	}
	r := replicatedPGRequest(route, list...)
	r.ModificationTime = osd.Time{Seconds: seconds}
	return r
}

// erasureOwnedPool creates the owned erasure-coded pool of a restriction
// test in slot 1 and registers its checked removal.
func erasureOwnedPool(t *testing.T, ctx context.Context, width erasureWidth, optimized, overwrites bool) poolReceipt {
	t.Helper()
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		r := nativePool(t, cleanup, "cleanup", nil)
		if !r.PoolsRemoved {
			t.Error("owned erasure-coded pool was not removed")
		}
		if slices.Contains(r.ECProfilesRemaining, width.profile) {
			t.Error("owned erasure-code profile was not removed", width.profile)
		}
	})
	created := nativePool(t, ctx, "create", map[string]any{"slot": 1, "pg_num": 8, "hashpspool": isReplicatedPGFixtureProfile(), "erasure": true, "width": width.name, "optimized": optimized, "plugin": "isa", "overwrites": overwrites})
	if created.PoolType != 3 || created.Size != width.size() || created.ECOptimized != optimized || created.Width != width.name || created.ErasureCodeProfile != width.profile ||
		created.ECOverwrites == nil || *created.ECOverwrites != overwrites {
		t.Fatal("pool is not the requested erasure-coded shape", created.PoolType, created.Size, created.ECOptimized, created.Width, created.ErasureCodeProfile, created.ECOverwrites)
	}
	return created
}

// TestCephOSDErasureOptimizedK2M2UnsupportedOperationsIntegration sends every
// operation an erasure-coded pool refuses that this client can put on the
// wire, on an optimized isa k=2,m=2 pool with overwrites over the four-OSD
// BlueStore topology, and compares each with the native client.
//
// The pinned PrimaryLogPG::do_osd_ops (v20.2.4) answers -EOPNOTSUPP (-95)
// for the five OMAP writes (OMAPSETVALS, OMAPSETHEADER, OMAPCLEAR,
// OMAPRMKEYS, OMAPRMKEYRANGE: pg_pool_t::supports_omap is false for an
// erasure-coded pool, and the check comes before the object is looked at),
// for MAPEXT, and for a write-mode CALL whose method reads object data
// (cls_hello turn_it_to_11: cls_cxx_read is a SYNC_READ, refused on EC). One
// head is seeded natively with 8 KiB and one xattr. Each operation is sent
// by Go to the primary shard, alone and beside a WRITEFULL, a SETXATTR or an
// APPEND in the same vector, and to an absent object. Required each time: a
// signed server refusal under its own submission, never an unknown outcome;
// aggregate -95; every operation echoed, the refused one with -95 and the
// others with result 0 and no output; and the native head unchanged in
// bytes, xattrs, user version and mtime, an absent object staying absent,
// so the mutation staged before the refused operation was not applied. The
// native client then sends the same vector as one librados C write op to the
// same object (OMAPSETHEADER and MAPEXT through the pinned rados CLI, which
// is the only native builder for them) and must get the same code and leave
// the same head. These are the pool's restrictions; the client sends the
// operations unchanged and advertises nothing for them.
//
// An optimized pool of Umbrella accepts the OMAP writes and the CALL. There
// Go sends each vector to an object of its own and the native client sends it
// to a second one. Both start as the same natively seeded bytes, xattr, OMAP
// entries and header, or absent. Required: a committed 0 with every operation
// at 0, the user version of the reply on the object, and on both objects
// exactly the bytes, xattrs, entries and header that the vector leaves. The
// CALL leaves the first 1,100 bytes in upper case and names its caller in the
// xattr amplified_by, which is the one difference between the two. An
// OMAPCLEAR of an absent object gets -ENOENT from both and creates nothing.
// MAPEXT stays refused, and the checks below are the same.
//
// Refused by the client before submission, with the transaction ID not
// consumed: BalanceReads and LocalizeReads with the erasure-coded placement,
// on the connection to the primary and on a connection the caller opened to
// the OSD of another shard. Nothing reaches that OSD: a request with either
// flag is never built for an erasure-coded shard. The native client's read
// with the same flag returns the object's bytes; which OSD served it is not
// observed here (the pinned Objecter::_calc_target picks a replica only on
// a replicated pool). Every owned OSD keeps its up_from across the test.
//
// Not verified: a request on the object-hash profile, which names no
// placement and so cannot be refused locally; TMAP and SYNC_READ, which this
// client has no opcode for; SET_CHUNK, the tier and cache operations, which
// the client refuses for an erasure-coded placement in their own contracts;
// other plugins; a degraded PG.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2UnsupportedOperationsIntegration(t *testing.T) {
	erasureUnsupportedOperations(t, erasureK2M2, true)
}

// The same operations and refusals on an optimized isa k=3,m=1 pool, whose
// primary shares the PG with two shards that may not lead.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1UnsupportedOperationsIntegration(t *testing.T) {
	erasureUnsupportedOperations(t, erasureK3M1, true)
}

// The same operations and refusals on an optimized isa k=4,m=2 pool over the
// six-OSD topology.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2UnsupportedOperationsIntegration(t *testing.T) {
	erasureUnsupportedOperations(t, erasureK4M2, true)
}

// The same operations and refusals on an isa k=2,m=2 pool with overwrites
// and without allow_ec_optimizations: the restrictions belong to the pool
// type, not to the optimized write path.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
func TestCephOSDErasureK2M2UnsupportedOperationsIntegration(t *testing.T) {
	erasureUnsupportedOperations(t, erasureK2M2, false)
}

func erasureUnsupportedOperations(t *testing.T, width erasureWidth, optimized bool) {
	if !nativeProfile().blueStore(width.topology) || !isReplicatedPGFixtureProfile() {
		t.Skipf("%s needs the BlueStore OSD topology %q and a replicated-PG profile", width, width.topology)
	}
	c, _, _, _ := replicatedPGFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	created := erasureOwnedPool(t, ctx, width, optimized, true)
	facts := erasurePoolMapFacts(t, ctx, c, created, width, optimized)
	const object, absent = "ec-unsupported", "ec-unsupported-absent"
	data := make([]byte, 8192)
	for i := range data {
		data[i] = byte(i*31 + 7)
	}
	poolSeed(t, ctx, 1, object, "", data, []nativeXattrEntry{{Name: []byte("a"), Value: []byte("alpha")}})
	route := poolPlace(t, ctx, 1, object, "")
	facts.checkPlacement(t, route)
	gone := poolPlace(t, ctx, 1, absent, "")
	facts.checkPlacement(t, gone)
	upFrom := erasureOSDUpFrom(t, ctx, c)
	connections := map[int32]*osd.Connection{}
	connection := func(r osdFixtureOracle) *osd.Connection {
		if connections[r.ID] == nil {
			connections[r.ID] = mutationConnection(t, c, ctx, r)
			t.Cleanup(func() { _ = connections[r.ID].Close() })
		}
		return connections[r.ID]
	}
	replaced := bytes.Repeat([]byte{0xa5}, 4096)
	cases := []struct {
		name    string
		object  string
		ops     []ecOp
		failing int
		// tool names the rados CLI command that is the native form of a
		// single operation the C write op cannot carry.
		tool, value string
		// accepted edits the seeded head, or the empty head of an absent
		// object, into what the vector leaves where the pool executes it.
		// Without it the pool answers -ENOENT.
		accepted func(*ecHead)
	}{
		{name: "omap-set", object: object, ops: []ecOp{ecOmapSet("k", []byte("v"))}, accepted: func(h *ecHead) { h.omap["k"] = []byte("v") }},
		{name: "omap-set-header", object: object, ops: []ecOp{ecOmapHeader("hdr")}, tool: "setomapheader", value: "hdr", accepted: func(h *ecHead) { h.header = []byte("hdr") }},
		{name: "omap-clear", object: object, ops: []ecOp{ecOmapClear()}, accepted: func(h *ecHead) { h.omap, h.header = nil, nil }},
		{name: "omap-remove-keys", object: object, ops: []ecOp{ecOmapRemove("k")}, accepted: func(h *ecHead) { delete(h.omap, "k") }},
		{name: "omap-remove-range", object: object, ops: []ecOp{ecOmapRemoveRange("a", "z")}, accepted: func(h *ecHead) {
			delete(h.omap, "b")
			delete(h.omap, "k")
		}},
		{name: "writefull-then-omap-set", object: object, ops: []ecOp{ecWriteFull(replaced), ecOmapSet("k", []byte("v"))}, failing: 1, accepted: func(h *ecHead) {
			h.data, h.omap["k"] = replaced, []byte("v")
		}},
		{name: "setxattr-then-omap-clear", object: object, ops: []ecOp{ecSetXattr("b", []byte("beta")), ecOmapClear()}, failing: 1, accepted: func(h *ecHead) {
			h.attrs["b"], h.omap, h.header = []byte("beta"), nil, nil
		}},
		{name: "omap-remove-keys-then-append", object: object, ops: []ecOp{ecOmapRemove("k"), ecAppend([]byte("tail"))}, accepted: func(h *ecHead) {
			delete(h.omap, "k")
			h.data = append(h.data, "tail"...)
		}},
		{name: "call-write-reading-data", object: object, ops: []ecOp{ecCallWrite("hello", "turn_it_to_11")}, accepted: func(h *ecHead) {
			h.data = h.data[:1100]
			for i, b := range h.data {
				if 'a' <= b && b <= 'z' {
					h.data[i] = b - 'a' + 'A'
				}
			}
		}},
		{name: "omap-set-absent", object: absent, ops: []ecOp{ecOmapSet("k", []byte("v"))}, accepted: func(h *ecHead) { h.omap["k"] = []byte("v") }},
		{name: "omap-clear-absent", object: absent, ops: []ecOp{ecOmapClear()}},
		{name: "writefull-then-omap-set-absent", object: absent, ops: []ecOp{ecWriteFull(replaced), ecOmapSet("k", []byte("v"))}, failing: 1, accepted: func(h *ecHead) {
			h.data, h.omap["k"] = replaced, []byte("v")
		}},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if optimized && erasureOptimizedAccepts() {
				var seed *ecHead
				if tc.object != absent {
					seed = &ecHead{data: data, attrs: map[string][]byte{"a": []byte("alpha")}, omap: map[string][]byte{"b": []byte("bravo"), "k": []byte("kilo"), "zz": {0, 0xff}}, header: []byte("seeded")}
				}
				mine, mirror := "ec-accepted-go-"+tc.name, "ec-accepted-native-"+tc.name
				target := poolPlace(t, ctx, 1, mine, "")
				facts.checkPlacement(t, target)
				erasureAcceptedVector(t, ctx, connection(target), ecRequest(target, 1700004000+uint32(i), tc.ops), tc.ops, mine, mirror, seed, tc.accepted, tc.value, c.Snapshot().GlobalID)
				return
			}
			target := route
			if tc.object == absent {
				target = gone
			}
			before := poolObserve(t, ctx, 1, tc.object, "", "")
			if (before.Code == -2) != (tc.object == absent) {
				t.Fatal("the object's presence before the vector differs", before.Code)
			}
			reply, err := connection(target).Request(ctx, ecRequest(target, 1700004000+uint32(i), tc.ops))
			if err := judgeRefusedVector(tc.ops, tc.failing, -95, reply, err); err != nil {
				t.Fatal("Go:", err)
			}
			if after := poolObserve(t, ctx, 1, tc.object, "", ""); !sameNativeHead(before, after) {
				t.Fatalf("the refused Go vector changed the native head: code %d version %d size %d, before code %d version %d size %d", after.Code, after.Version, len(after.Data), before.Code, before.Version, len(before.Data))
			}
			var code int32
			var n nativeOpReceipt
			if tc.tool != "" {
				nativePoolResult(t, ctx, "nativeop", map[string]any{"action": "tool", "slot": 1, "object": tc.object, "tool": tc.tool, "value": tc.value}, &n)
				if n.NativeOp.Tool == nil || n.NativeOp.Tool.Code == nil || n.NativeOp.Tool.Exit == 0 {
					t.Fatalf("the native rados %s was not refused with a readable code: %+v", tc.tool, n.NativeOp.Tool)
				}
				code = *n.NativeOp.Tool.Code
			} else {
				n = nativeOpWrite(t, ctx, tc.object, tc.ops)
				code = *n.NativeOp.Aggregate
			}
			if code != -95 || !sameNativeHead(before, n.NativeOp.Before) || !sameNativeHead(before, n.NativeOp.After) {
				t.Fatalf("native: code %d, head after code %d version %d size %d; want -95 and the head unchanged at version %d", code, n.NativeOp.After.Code, n.NativeOp.After.Version, len(n.NativeOp.After.Data), before.Version)
			}
			t.Logf("Go and native: -95 at operation %d of %d, head unchanged (code %d, version %d)", tc.failing, len(tc.ops), before.Code, before.Version)
		})
		if t.Failed() {
			return
		}
	}
	t.Run("mapext", func(t *testing.T) {
		before := poolObserve(t, ctx, 1, object, "", "")
		ops := []ecOp{{op: osd.Operation{Code: osd.MapExt, Length: uint64(len(data)), MapExt: osd.MapExtInput{MaxOutputBytes: 4096}}}}
		reply, err := connection(route).Request(ctx, replicatedPGRequest(route, ops[0].op))
		if err := judgeRefusedVector(ops, 0, -95, reply, err); err != nil {
			t.Fatal("Go:", err)
		}
		var n nativeOpReceipt
		nativePoolResult(t, ctx, "nativeop", map[string]any{"action": "tool", "slot": 1, "object": object, "tool": "mapext", "value": ""}, &n)
		if n.NativeOp.Tool == nil || n.NativeOp.Tool.Code == nil || *n.NativeOp.Tool.Code != -95 || !sameNativeHead(before, n.NativeOp.After) {
			t.Fatalf("native rados mapext: %+v", n.NativeOp.Tool)
		}
	})
	t.Run("replica-directed-reads-not-sent", func(t *testing.T) {
		o := connection(route)
		read := osd.Operation{Code: osd.Read, Length: 64}
		first, err := o.Request(ctx, replicatedPGRequest(route, read))
		if err != nil || !bytes.Equal(first.Operations[0].Data, data[:64]) {
			t.Fatal("plain read at the primary", err)
		}
		// The first position of the acting set the primary does not hold.
		other := route.Acting[(int(route.Shard)+1)%len(route.Acting)]
		elsewhere := poolPlaceOn(t, ctx, 1, object, "", &other)
		if elsewhere.ID != other || elsewhere.ID == route.ID || elsewhere.PrimaryID != route.ID {
			t.Fatalf("native placement of osd.%d in the acting set differs: %+v", other, elsewhere)
		}
		away := connection(elsewhere)
		// Ordered: the requests naming the primary come first, so a client
		// that sent one would fail here before any reaches another shard.
		for _, tc := range []struct {
			name              string
			on                *osd.Connection
			route             osdFixtureOracle
			op                osd.Operation
			balance, localize bool
		}{
			{"balance read at the primary", o, route, read, true, false},
			{"localize stat at the primary", o, route, osd.Operation{Code: osd.Stat}, false, true},
			{"both flags at the primary", o, route, read, true, true},
			{"balance read at another shard's OSD", away, elsewhere, read, true, false},
			{"localize read at another shard's OSD", away, elsewhere, read, false, true},
		} {
			r := replicatedPGRequest(tc.route, tc.op)
			r.Placement.Primary = route.ID
			r.BalanceReads, r.LocalizeReads = tc.balance, tc.localize
			reply, err := tc.on.Request(ctx, r)
			var server *osd.Error
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(err, cephosd.ErrOperation) || errors.As(err, &server) || errors.As(err, &unknown) || reply.Submission != (osd.Submission{}) || reply.Transaction != 0 {
				t.Fatalf("%s: an erasure-coded replica-directed read was transmitted: submission %+v, error %v", tc.name, reply.Submission, err)
			}
		}
		next, err := o.Request(ctx, replicatedPGRequest(route, read))
		if err != nil || next.Transaction != first.Transaction+1 || !bytes.Equal(next.RawData, first.RawData) {
			t.Fatal("a refusal consumed a transaction ID or broke the connection", first.Transaction, next.Transaction, err)
		}
		for _, flag := range []string{"balance", "localize"} {
			var n nativeOpReceipt
			nativePoolResult(t, ctx, "nativeop", map[string]any{"action": "read", "slot": 1, "object": object, "offset": 0, "length": 64, "flag": flag}, &n)
			if n.NativeOp.Read == nil || n.NativeOp.Read.Aggregate < 0 || !bytes.Equal(n.NativeOp.Read.Data, data[:64]) {
				t.Fatalf("native read with %s: %+v", flag, n.NativeOp.Read)
			}
		}
	})
	if after := erasureOSDUpFrom(t, ctx, c); !maps.Equal(upFrom, after) {
		t.Fatal("an owned OSD restarted or left during the test", upFrom, after)
	}
	if final := poolObserve(t, ctx, 1, object, "", ""); !bytes.Equal(final.Data, data) || !sameXattrMaps(rcNativeAttrs(final.Attributes), map[string][]byte{"a": []byte("alpha")}) {
		t.Fatal("the seeded head differs at the end")
	}
	if final := poolObserve(t, ctx, 1, absent, "", ""); final.Code != -2 {
		t.Fatal("the absent object exists at the end", final.Code)
	}
}

// erasureAcceptedVector sends one vector that the pool executes by Go to the
// object mine and natively to mirror, both seeded as seed or left absent, and
// requires on both the head that accepted makes of it. header is the value of
// a vector whose native form is the rados CLI, and empty for the others.
func erasureAcceptedVector(t *testing.T, ctx context.Context, o *osd.Connection, request osd.Request, ops []ecOp, mine, mirror string, seed *ecHead, accepted func(*ecHead), header string, gid uint64) {
	t.Helper()
	want := ecHead{attrs: map[string][]byte{}, omap: map[string][]byte{}}
	if seed != nil {
		for _, name := range []string{mine, mirror} {
			seedReadCompound(t, ctx, 1, name, seed.data, seed.attrs, seed.omap)
			nativeOmapHeader(t, ctx, name, string(seed.header))
			checkECHead(t, "seed of "+name, poolOmapState(t, ctx, 1, name), *seed)
		}
		want = ecHead{data: bytes.Clone(seed.data), attrs: maps.Clone(seed.attrs), omap: maps.Clone(seed.omap), header: seed.header}
	}
	before := poolObserve(t, ctx, 1, mine, "", "")
	if (before.Code == -2) != (seed == nil) {
		t.Fatal("the object's presence before the vector differs", before.Code)
	}
	reply, err := o.Request(ctx, request)
	if accepted == nil {
		if err := judgeRefusedVector(ops, 0, -2, reply, err); err != nil {
			t.Fatal("Go:", err)
		}
		n := nativeOpWrite(t, ctx, mirror, ops)
		if after := poolObserve(t, ctx, 1, mine, "", ""); *n.NativeOp.Aggregate != -2 || after.Code != -2 || n.NativeOp.After.Code != -2 {
			t.Fatalf("native: code %d; the object of Go is %d and the native one %d, want both absent", *n.NativeOp.Aggregate, after.Code, n.NativeOp.After.Code)
		}
		t.Log("Go and native: -2, and the object stays absent")
		return
	}
	if err := judgeAcceptedVector(ops, reply, err); err != nil {
		t.Fatal("Go:", err)
	}
	if header != "" {
		nativeOmapHeader(t, ctx, mirror, header)
	} else {
		n := nativeOpWrite(t, ctx, mirror, ops)
		if *n.NativeOp.Aggregate != 0 {
			t.Fatal("the native vector was refused", *n.NativeOp.Aggregate)
		}
		for _, call := range n.NativeOp.Calls {
			if call.Prval != 0 {
				t.Fatal("the native CALL failed", call.Prval)
			}
		}
	}
	accepted(&want)
	got, native := poolOmapState(t, ctx, 1, mine), poolOmapState(t, ctx, 1, mirror)
	if got.Version != reply.UserVersion || got.Version <= before.Version || got.Seconds != int64(request.ModificationTime.Seconds) {
		t.Fatalf("the object has user version %d and mtime %d; the reply says %d, the request %d", got.Version, got.Seconds, reply.UserVersion, request.ModificationTime.Seconds)
	}
	if slices.ContainsFunc(ops, func(o ecOp) bool { return o.op.Code == osd.Call }) {
		// The method writes the name of its caller.
		const attr = "amplified_by"
		goCaller, nativeCaller := callXattrs(got)[attr], callXattrs(native)[attr]
		self := fmt.Appendf(nil, "client.%d ", gid)
		if !bytes.HasPrefix(goCaller, self) || !bytes.HasPrefix(nativeCaller, []byte("client.")) || bytes.HasPrefix(nativeCaller, self) {
			t.Fatalf("%s is %q on the object of Go (client.%d) and %q on the native one", attr, goCaller, gid, nativeCaller)
		}
		other := want
		other.attrs = maps.Clone(want.attrs)
		want.attrs[attr], other.attrs[attr] = goCaller, nativeCaller
		checkECHead(t, "Go", got, want)
		checkECHead(t, "native", native, other)
	} else {
		checkECHead(t, "Go", got, want)
		checkECHead(t, "native", native, want)
	}
	t.Logf("Go and native: 0, and the same head of %d bytes, %d xattrs, %d OMAP entries and a %d-byte header", len(want.data), len(want.attrs), len(want.omap), len(want.header))
}

func TestErasureAcceptedVectorJudgement(t *testing.T) {
	ops := []ecOp{ecWriteFull([]byte("x")), ecOmapSet("k", []byte("v"))}
	good := func() osd.Reply {
		return osd.Reply{Transaction: 7, Submission: osd.Submission{Transaction: 7}, Flags: cephosd.FlagOnDisk, Operations: []osd.OperationResult{{Code: osd.WriteFull}, {Code: osd.SetOmapValues}}}
	}
	if err := judgeAcceptedVector(ops, good(), nil); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*osd.Reply){
		"aggregate":      func(r *osd.Reply) { r.Code = -95 },
		"not committed":  func(r *osd.Reply) { r.Flags = 0 },
		"submission":     func(r *osd.Reply) { r.Submission.Transaction = 6 },
		"missing op":     func(r *osd.Reply) { r.Operations = r.Operations[:1] },
		"per-op result":  func(r *osd.Reply) { r.Operations[1].Result = -95 },
		"another opcode": func(r *osd.Reply) { r.Operations[1].Code = osd.ClearOmap },
		"output":         func(r *osd.Reply) { r.Operations[0].Data = []byte("x") },
	} {
		r := good()
		edit(&r)
		if judgeAcceptedVector(ops, r, nil) == nil {
			t.Error("accepted:", name)
		}
	}
	if judgeAcceptedVector(ops, good(), errors.New("lost")) == nil {
		t.Error("accepted a failed request")
	}
}

func TestErasureHeadJudgement(t *testing.T) {
	var state omapWriteState
	raw := `{"code":0,"data":"eA==","attributes":[{"name":"YQ==","value":"YjE="}],"header":"aGRy",
		"omap":{"operations":[{"result":0,"more":false,"entries":[{"key":"aw==","value":"dg=="}]},{"result":0,"entries":[]}]}}`
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		t.Fatal(err)
	}
	good := func() ecHead {
		return ecHead{data: []byte("x"), attrs: map[string][]byte{"a": []byte("b1")}, omap: map[string][]byte{"k": []byte("v")}, header: []byte("hdr")}
	}
	if err := judgeECHead(t, state, good()); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*ecHead){
		"bytes":         func(h *ecHead) { h.data = []byte("y") },
		"xattr":         func(h *ecHead) { h.attrs["a"] = nil },
		"OMAP value":    func(h *ecHead) { h.omap["k"] = []byte("w") },
		"missing entry": func(h *ecHead) { h.omap["l"] = nil },
		"extra entry":   func(h *ecHead) { h.omap = nil },
		"header":        func(h *ecHead) { h.header = nil },
	} {
		want := good()
		edit(&want)
		if judgeECHead(t, state, want) == nil {
			t.Error("accepted another", name)
		}
	}
	state.Code = -2
	if judgeECHead(t, state, good()) == nil {
		t.Error("accepted an absent object")
	}
}

// erasureOSDUpFrom reads, through the Go client's own MON session, the
// up_from epoch of every OSD that is up and in: a daemon that restarted or
// left shows a different epoch or is missing.
func erasureOSDUpFrom(t *testing.T, ctx context.Context, c *control.Client) map[int32]uint32 {
	t.Helper()
	dump, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"osd dump","format":"json"}`)})
	if err != nil {
		t.Fatal("authenticated osd dump", err)
	}
	var osdMap struct {
		OSDs []struct {
			ID     int32  `json:"osd"`
			Up     int    `json:"up"`
			In     int    `json:"in"`
			UpFrom uint32 `json:"up_from"`
		} `json:"osds"`
	}
	if err := json.Unmarshal(dump.Data, &osdMap); err != nil || len(osdMap.OSDs) == 0 {
		t.Fatal("authenticated osd dump lists no OSDs", err)
	}
	result := map[int32]uint32{}
	for _, entry := range osdMap.OSDs {
		if entry.Up == 1 && entry.In == 1 {
			result[entry.ID] = entry.UpFrom
		}
	}
	return result
}
