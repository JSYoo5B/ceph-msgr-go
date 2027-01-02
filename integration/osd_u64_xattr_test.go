package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type u64XattrNativeInput struct {
	Phase      string  `json:"phase"`
	Object     string  `json:"object"`
	Mirror     string  `json:"mirror"`
	Stored     *[]byte `json:"stored"`
	Exists     bool    `json:"exists"`
	Action     string  `json:"action"`
	Comparison uint8   `json:"comparison"`
	Operand    uint64  `json:"operand"`
	Flags      uint32  `json:"flags"`
}

type u64XattrNativeReceipt struct {
	Commit       string              `json:"source_commit"`
	Phase        string              `json:"phase"`
	Object       string              `json:"object"`
	Mirror       string              `json:"mirror"`
	Before       nativeXattrSnapshot `json:"before"`
	After        nativeXattrSnapshot `json:"after"`
	MirrorBefore nativeXattrSnapshot `json:"mirror_before"`
	MirrorAfter  nativeXattrSnapshot `json:"mirror_after"`
	Native       *struct {
		Code          int32  `json:"code"`
		Version       uint64 `json:"version"`
		RawComparison bool   `json:"raw_cmp_per_op_result_available"`
	} `json:"native"`
}

func nativeU64Xattr(t *testing.T, ctx context.Context, input u64XattrNativeInput) u64XattrNativeReceipt {
	t.Helper()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	data, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	if err := testcluster.ControlDaemonInput(ctx, dir, "verify", "osd-u64-xattr", "compare", testcluster.ControlInput{Name: "osd-u64-xattr-input.json", Data: data}); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(filepath.Join(dir, "osd-u64-xattr-result.json"))
	if err != nil {
		t.Fatal(err)
	}
	var result u64XattrNativeReceipt
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if !testcluster.FixtureSource(result.Commit) || result.Phase != input.Phase || result.Object != input.Object || result.Mirror != input.Mirror || !xattrSnapshotEqual(result.Before, result.After, true) {
		t.Fatal("native U64 identity or subject preservation differs", result)
	}
	if input.Phase == "execute" && (result.Native == nil || result.Native.RawComparison) {
		t.Fatal("missing or invented native U64 result")
	}
	return result
}

// TestCephOSDU64XattrIntegration compares Go CMPXATTR in U64 mode with a
// native C++ twin using ObjectOperation::cmpxattr(name, op, uint64_t) (the C
// ABI is string-only) on separate owned objects seeded alike. The server
// parses the stored value as a decimal with from_chars and does not require
// full consumption, so "19suffix" and "19\0tail" compare as 19; leading signs,
// whitespace and overflow are -22; a true comparison is +1 and a false one
// -125 (ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc). The product never
// parses stored values. The native C++ API exposes no per-op comparison
// result, so only native aggregates and effects are compared. Not verified:
// snapshot comparisons, EC and primary failure.
//
//ceph:cluster key_type=aes osd=1 osd_store=bluestore osd_native_clients=1 run=^TestCephOSD(U64Xattr|WriteSame|SparseRead|SnapshotSparseRead|SnapshotMapExt)Integration$
//ceph:cluster key_type=aes osd=1 osd_store=bluestore osd_native_clients=1 osd_profile=replicated-pg-v8 run=^TestCephOSD(U64Xattr|WriteSame)Integration$
//scenario:covers CLIENT to OSD
func TestCephOSDU64XattrIntegration(t *testing.T) {
	compare := cppComparison(t, "CEPH_MSGR_NATIVE_U64_XATTR_ORACLE")
	c, _, base, _ := profileFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 360*time.Second)
	defer cancel()
	prepared := false
	t.Cleanup(func() {
		if prepared {
			cleanup, stop := context.WithTimeout(context.Background(), 40*time.Second)
			defer stop()
			if !nativeOmapWrite(t, cleanup, base, "cleanup", omapWriteInput{}).Cleanup.Removed {
				t.Error("owned U64 comparison cleanup failed")
			}
		}
	})
	owned := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: []byte("owned-u64-baseline\x00\xff")}, Reserve: 1})
	prepared = true
	if len(owned.Objects) != 2 {
		t.Fatal("U64 subject/mirror ownership missing")
	}
	subject, mirror := owned.Objects[0], owned.Objects[1]
	route := profilePlacement(t, ctx, subject)
	connection := mutationConnection(t, c, ctx, route)
	defer cleanuptest.Close(connection)
	type testCase struct {
		name, action    string
		stored          *[]byte
		operand         uint64
		comparison      osd.XattrComparison
		flags           osd.OperationFlags
		exists          bool
		code, cmpResult int32
	}
	stored := func(s string) *[]byte { b := []byte(s); return &b }
	var cases []testCase
	const high uint64 = 1<<63 | 19
	for _, action := range []string{"read", "write"} {
		for comparison := osd.XattrEqual; comparison <= osd.XattrLessEqual; comparison++ {
			for index, operand := range []uint64{high - 1, high, high + 1} {
				truth := []bool{false, operand == high, operand != high, operand > high, operand >= high, operand < high, operand <= high}[comparison]
				code, cmp := int32(0), int32(1)
				if !truth {
					code, cmp = -125, -125
				} else if action == "read" {
					code = 1
				}
				cases = append(cases, testCase{name: fmt.Sprintf("%s/op-%d/order-%d", action, comparison, index-1), action: action, stored: stored(fmt.Sprint(high)), operand: operand, comparison: comparison, exists: true, code: code, cmpResult: cmp})
			}
		}
	}
	for _, tc := range []struct {
		name    string
		stored  *[]byte
		operand uint64
		code    int32
	}{
		{name: "max uint64", stored: stored("18446744073709551615"), operand: ^uint64(0), code: 1},
		{name: "empty stored zero", stored: stored(""), operand: 0, code: 1}, {name: "missing attr zero", stored: nil, operand: 0, code: 1},
		{name: "decimal prefix", stored: stored("19suffix"), operand: 19, code: 1}, {name: "NUL suffix", stored: stored("19\x00tail"), operand: 19, code: 1}, {name: "leading zeros", stored: stored("00019"), operand: 19, code: 1},
		{name: "whitespace", stored: stored(" 19"), operand: 19, code: -22}, {name: "plus sign", stored: stored("+19"), operand: 19, code: -22}, {name: "minus sign", stored: stored("-19"), operand: 19, code: -22},
		{name: "non numeric", stored: stored("bad"), operand: 0, code: -22}, {name: "NUL prefix", stored: stored("\x0019"), operand: 19, code: -22}, {name: "overflow", stored: stored("18446744073709551616"), operand: 0, code: -22},
	} {
		cases = append(cases, testCase{name: tc.name, action: "read", stored: tc.stored, operand: tc.operand, comparison: osd.XattrEqual, exists: true, code: tc.code, cmpResult: tc.code})
	}
	cases = append(cases,
		testCase{name: "missing object", action: "read", comparison: osd.XattrEqual, exists: false, code: -2, cmpResult: 0},
		testCase{name: "staged data rollback", action: "staged-write", stored: stored("19"), operand: 18, comparison: osd.XattrEqual, exists: true, code: -125, cmpResult: -125},
		testCase{name: "FAILOK false guard commits", action: "write", stored: stored("19"), operand: 18, comparison: osd.XattrEqual, flags: osd.FailOK, exists: true, cmpResult: -125},
		testCase{name: "FAILOK invalid numeric commits", action: "write", stored: stored("bad"), operand: 18, comparison: osd.XattrEqual, flags: osd.FailOK, exists: true, cmpResult: -22},
	)
	type evidence struct {
		Name    string                 `json:"name"`
		Input   u64XattrNativeInput    `json:"input"`
		Native  *u64XattrNativeReceipt `json:"native,omitempty"`
		Go      osd.Reply              `json:"go_reply"`
		GoError string                 `json:"go_error,omitempty"`
		After   u64XattrNativeReceipt  `json:"after"`
	}
	var receipts []evidence
	defer func() {
		data, err := json.Marshal(receipts)
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "osd-u64-xattr-results.json"), data)
		}
		if err != nil {
			t.Error("U64 comparison evidence", err)
		}
	}()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := u64XattrNativeInput{Phase: "seed", Object: subject, Mirror: mirror, Stored: tc.stored, Exists: tc.exists, Action: tc.action, Comparison: uint8(tc.comparison), Operand: tc.operand, Flags: uint32(tc.flags)}
			seed := nativeU64Xattr(t, ctx, input)
			input.Phase = "execute"
			var native *u64XattrNativeReceipt
			if compare {
				result := nativeU64Xattr(t, ctx, input)
				native = &result
			}
			if compare && (native.Native.Code != tc.code || !xattrSnapshotEqual(seed.After, native.Before, true)) {
				t.Fatal("independent native result differs", native.Native, tc.code)
			}
			data := make([]byte, 8)
			binary.LittleEndian.PutUint64(data, tc.operand)
			ops := []osd.Operation{}
			if tc.action == "staged-write" {
				ops = append(ops, osd.Operation{Code: osd.Write, Offset: 1, Length: 3, Data: []byte{'N', 0, 255}})
			}
			cmpIndex := len(ops)
			ops = append(ops, osd.Operation{Code: osd.CompareXattr, Flags: tc.flags, Xattr: osd.XattrInput{Name: "number", Comparison: tc.comparison, Mode: osd.XattrU64}, Data: data})
			if tc.action != "read" {
				ops = append(ops, osd.Operation{Code: osd.SetXattr, Xattr: osd.XattrInput{Name: "marker"}, Data: []byte("u64-native-marker")}, osd.Operation{Code: osd.RemoveXattr, Xattr: osd.XattrInput{Name: "remove"}})
			}
			request := profileRequest(route, ops...)
			if tc.action != "read" {
				request.ModificationTime = osd.Time{Seconds: 1700000001}
			}
			reply, err := connection.Request(ctx, request)
			goError := ""
			if err != nil {
				goError = err.Error()
			}
			receiptIndex := len(receipts)
			receipts = append(receipts, evidence{Name: tc.name, Input: input, Native: native, Go: reply, GoError: goError})
			if tc.code < 0 {
				var server *osd.Error
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(err, &server) || server.Code != tc.code || errors.As(err, &unknown) {
					t.Fatal("known numeric refusal differs", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if reply.Code != tc.code || len(reply.Operations) != len(ops) || reply.Transaction == 0 || reply.Submission.Transaction != reply.Transaction || reply.MapEpoch < route.Epoch || reply.Object != subject || reply.RetryAttempt != 0 || len(reply.RawData) != 0 {
				t.Fatal("numeric reply identity/result lost", reply)
			}
			expectedSeed := route.Hash
			if request.Placement != nil {
				expectedSeed = request.Placement.PG.Seed
			}
			if reply.PG.Pool != uint64(route.Pool) || reply.PG.Seed != expectedSeed || reply.GlobalID == 0 || reply.Submission.GlobalID != reply.GlobalID || reply.Submission.MapEpoch != route.Epoch {
				t.Fatal("numeric reply placement/session identity differs", reply)
			}

			result := reply.Operations[cmpIndex]
			if result.Result != tc.cmpResult || result.Xattr.ComparisonMode != 2 || result.Xattr.ValueLength != 8 || len(result.Data) != 0 {
				t.Fatal("raw numeric union/result lost", result)
			}
			if tc.action != "read" && tc.code >= 0 && reply.Flags&cephosd.FlagOnDisk == 0 {
				t.Fatal("numeric guarded write lacks ONDISK")
			}
			input.Phase = "observe"
			after := nativeU64Xattr(t, ctx, input)
			receipts[receiptIndex].After = after
			if compare && !xattrSnapshotEqual(after.After, native.MirrorAfter, false) {
				t.Fatal("Go guarded effects differ from independent native", after.After, native.MirrorAfter)
			}
			if tc.action == "read" || tc.code < 0 {
				if !xattrSnapshotEqual(after.After, seed.After, true) || compare && !xattrSnapshotEqual(native.MirrorAfter, native.MirrorBefore, true) {
					t.Fatal("read/refused vector changed object state")
				}
				if tc.code >= 0 && reply.UserVersion != seed.After.Version {
					t.Fatal("read user version differs")
				}
			} else if after.After.Version <= seed.After.Version || compare && native.MirrorAfter.Version <= native.MirrorBefore.Version {
				t.Fatal("successful guarded write did not advance version")
			}
			if tc.action != "read" && tc.code >= 0 {
				attrs := xattrInventory(after.After)
				if attrs["marker"] != "u64-native-marker" || !bytes.Equal(after.After.Data, seed.After.Data) {
					t.Fatal("guarded effects", after.After)
				}
				if _, ok := attrs["remove"]; ok {
					t.Fatal("guarded removal missing")
				}
			}
			if tc.action == "staged-write" && !bytes.Equal(after.After.Data, seed.After.Data) {
				t.Fatal("failed numeric guard retained staged data")
			}
			t.Logf("%s: compared=%t Go=%d per-op=%d mode=%d caller=%d", tc.name, compare, reply.Code, result.Result, result.Xattr.ComparisonMode, tc.operand)
		})
	}
}
