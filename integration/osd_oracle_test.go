package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

func writeBoundedOSDEvidence(path string, data []byte, limit int) error {
	if len(data) > limit {
		return fmt.Errorf("%s: %d bytes exceeds limit %d", filepath.Base(path), len(data), limit)
	}
	return testcluster.WritePublicEvidence(path, data)
}

func TestBoundedOSDEvidence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "receipt.json")
	if err := writeBoundedOSDEvidence(path, []byte("{}"), 1); err == nil || !strings.Contains(err.Error(), "exceeds limit") {
		t.Fatal("oversized evidence", err)
	}
	if err := writeBoundedOSDEvidence(dir, []byte("{}"), 2); err == nil {
		t.Fatal("write failure ignored")
	}
	if err := writeBoundedOSDEvidence(path, []byte("{}"), 2); err != nil {
		t.Fatal(err)
	}
}

func localOSDRefusal(reply osd.Reply, err, want error) bool {
	return want != nil && errors.Is(err, want) && reply.Submission == (osd.Submission{}) && reply.Transaction == 0 && len(reply.RawFront) == 0
}

func TestLocalOSDRefusal(t *testing.T) {
	if !localOSDRefusal(osd.Reply{}, fmt.Errorf("placement: %w", cephosd.ErrRequest), cephosd.ErrRequest) {
		t.Fatal("wrapped refusal")
	}
	if localOSDRefusal(osd.Reply{}, context.Canceled, cephosd.ErrRequest) ||
		localOSDRefusal(osd.Reply{}, cephosd.ErrOperation, cephosd.ErrRequest) ||
		localOSDRefusal(osd.Reply{Submission: osd.Submission{Transaction: 1}}, cephosd.ErrRequest, cephosd.ErrRequest) {
		t.Fatal("unrelated error or submitted request passed")
	}
}

func hasPGEntry(entries []cephosd.PGListEntry, route osdFixtureOracle) bool {
	for _, e := range entries {
		if e.Namespace == route.Namespace && e.Object == route.Name {
			return true
		}
	}
	return false
}

func TestPGEntryIdentity(t *testing.T) {
	route := osdFixtureOracle{Name: "owned", Namespace: "ns"}
	entries := []cephosd.PGListEntry{{Namespace: "other", Object: "owned"}, {Namespace: "ns", Object: "other"}}
	if hasPGEntry(nil, route) || hasPGEntry(entries, route) || !hasPGEntry(append(entries, cephosd.PGListEntry{Namespace: "ns", Object: "owned"}), route) {
		t.Fatal("page must include the owned object in its namespace")
	}
}

func checkOperationResults(ops []osd.Operation, got []osd.OperationResult, want []int32) error {
	if len(got) != len(ops) || want != nil && len(want) != len(ops) {
		return fmt.Errorf("operations=%d replies=%d expectations=%d", len(ops), len(got), len(want))
	}
	for i, result := range got {
		var code int32
		if want != nil {
			code = want[i]
		}
		if result.Code != ops[i].Code || result.Result != code {
			return fmt.Errorf("operation %d: opcode %#x result %d, want %#x result %d", i, result.Code, result.Result, ops[i].Code, code)
		}
	}
	return nil
}

func TestOperationResults(t *testing.T) {
	ops := []osd.Operation{{Code: osd.GetXattrs}, {Code: osd.SetXattr}}
	reply := []osd.OperationResult{{Code: osd.GetXattrs, Result: -2}, {Code: osd.SetXattr}}
	want := []int32{-2, 0}
	if err := checkOperationResults(ops, reply, want); err != nil {
		t.Fatal(err)
	}
	if checkOperationResults(ops, reply[:1], want) == nil || checkOperationResults(ops, reply, nil) == nil || checkOperationResults(ops, reply, []int32{0, -2}) == nil {
		t.Fatal("missing or misplaced failure")
	}
	reply[1].Code = osd.GetXattrs
	if checkOperationResults(ops, reply, want) == nil {
		t.Fatal("wrong opcode")
	}
}

func checkXattrLists(ops []osd.Operation, native xattrNativeResult) error {
	lists := native.Vector.Lists
	index := 0
	for i, op := range ops {
		if op.Code != osd.GetXattrs {
			continue
		}
		if index >= len(lists) || lists[index].Index != i {
			return fmt.Errorf("missing GETALL receipt for operation %d", i)
		}
		if native.Vector.Code >= 0 && lists[index].Code < 0 && op.Flags&osd.FailOK == 0 {
			return fmt.Errorf("GETALL %d failed with %d", i, lists[index].Code)
		}
		index++
	}
	if len(lists) != index {
		return fmt.Errorf("got %d GETALL receipts, want %d", len(lists), index)
	}
	return nil
}

func TestXattrListInventory(t *testing.T) {
	ops := []osd.Operation{{Code: osd.Read}, {Code: osd.GetXattrs}}
	for lists, want := range map[string]bool{`[]`: false, `[{"index":0}]`: false, `[{"index":1},{"index":1}]`: false, `[{"index":1,"code":-2}]`: false, `[{"index":1}]`: true} {
		var native xattrNativeResult
		if err := json.Unmarshal([]byte(lists), &native.Vector.Lists); err != nil {
			t.Fatal(err)
		}
		if (checkXattrLists(ops, native) == nil) != want {
			t.Fatal(lists)
		}
	}
}

func sameCopyEffect(copied, after omapWriteState) bool {
	return copied.Code == 0 && after.Code == 0 && copied.Version != 0 && after.Version == copied.Version && after.Seconds == copied.Seconds && after.Nanos == copied.Nanos && bytes.Equal(after.Data, copied.Data)
}

func TestCopyEffectAfterReopen(t *testing.T) {
	var first omapWriteState
	first.Version, first.Data = 1, []byte("original")
	if !sameCopyEffect(first, first) {
		t.Fatal("unchanged destination")
	}
	later := first
	later.Version++
	if sameCopyEffect(first, later) {
		t.Fatal("second version with the same bytes")
	}
	later = first
	later.Data = []byte("replacement")
	if sameCopyEffect(first, later) {
		t.Fatal("copied the replacement source")
	}
}

// The fixture archives the PG seed and namespace. The host collector
// needs to read them even when a container published the request.
func osdOracleInput(kind string, data []byte) testcluster.ControlInput {
	return testcluster.ControlInput{Name: kind + "-input.json", Data: data, Private: kind != "osd-pg-list"}
}

func TestOSDOracleInputVisibility(t *testing.T) {
	for kind, private := range map[string]bool{"osd-pg-list": false, "osd-mutation": true, "osd-omap-write": true} {
		in := osdOracleInput(kind, []byte("{}"))
		if in.Name != kind+"-input.json" || in.Private != private || string(in.Data) != "{}" {
			t.Fatal(kind, in)
		}
	}
}
