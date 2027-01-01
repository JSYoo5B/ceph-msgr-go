package osd

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestListingCursorAndRequestFields(t *testing.T) {
	maxCursor := cephosd.HObject{Max: true, Pool: math.MinInt64}
	check := func(h cephosd.HObject) error {
		var e wire.Encoder
		encodeHObject(&e, h)
		_, err := DecodePGCursor(e.Data)
		return err
	}
	if err := check(maxCursor); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*cephosd.HObject){
		"key":       func(h *cephosd.HObject) { h.Key = "k" },
		"object":    func(h *cephosd.HObject) { h.Name = "o" },
		"namespace": func(h *cephosd.HObject) { h.Namespace = "n" },
		"pool":      func(h *cephosd.HObject) { h.Pool = 7 },
		"hash":      func(h *cephosd.HObject) { h.Hash = 1 },
		"snap":      func(h *cephosd.HObject) { h.Snap = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := maxCursor
			edit(&bad)
			if err := check(bad); !errors.Is(err, ErrRequest) {
				t.Fatal(err)
			}
		})
	}
	old := initialPGCursor()
	old[0] = 3
	if _, err := DecodePGCursor(old); !errors.Is(err, wire.ErrVersion) {
		t.Fatal(err)
	}
	r := pgListNativeRequest()
	if _, err := EncodePGListRequest(r, oracleFeatures&^featurePGID64, 4096); !errors.Is(err, ErrFeatures) {
		t.Fatal(err)
	}
	r.Erasure = true
	r.Shard = 127
	if _, err := EncodePGListRequestV8(r, v8OracleFeatures, 4096); err != nil {
		t.Fatal(err)
	}
	r.Shard++
	if _, err := EncodePGListRequestV8(r, v8OracleFeatures, 4096); !errors.Is(err, ErrRequest) {
		t.Fatal(err)
	}
}

func TestScrubListingFields(t *testing.T) {
	base := PGListRequest{scrub: []byte{1}}
	if _, _, err := pgListPayload(base, nil); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*PGListRequest){
		"filter": func(r *PGListRequest) { r.Filter = &cephosd.PGListFilter{} },
		"count":  func(r *PGListRequest) { r.Count++ },
		"epoch":  func(r *PGListRequest) { r.StartEpoch++ },
		"cursor": func(r *PGListRequest) { r.Cursor = initialPGCursor() },
	} {
		t.Run(name, func(t *testing.T) {
			bad := base
			edit(&bad)
			if _, _, err := pgListPayload(bad, nil); !errors.Is(err, ErrRequest) {
				t.Fatal(err)
			}
		})
	}
	var data wire.Encoder
	data.Struct(1, 1, make([]byte, 8))
	r := ScrubListRequest{MaxReturn: 1, MaxOutputBytes: uint32(len(data.Data))}
	reply := Reply{Operations: []OperationResult{{Code: ceph.OSDOpScrubList, PayloadLength: r.MaxOutputBytes, Data: data.Data}}}
	if err := ValidateScrubListReply(r, reply, false); err != nil {
		t.Fatal(err)
	}
	r.MaxOutputBytes--
	if err := ValidateScrubListReply(r, reply, false); err == nil || !strings.Contains(err.Error(), "budget") {
		t.Fatal(err)
	}
}

func TestSnapshotListingFields(t *testing.T) {
	head := Clone{ID: cephosd.NoSnap}
	data := encodeSnapList(2, 1, []Clone{head}, 3, nil)
	op := Operation{Code: ceph.OSDOpListSnaps, ListSnaps: ListSnapsInput{MaxOutputBytes: uint32(len(data))}}
	echo := OperationResult{Code: op.Code, PayloadLength: uint32(len(data)), Data: data}
	check := func(v OperationResult) error { return validateListSnapsReply(op, v, outputPolicy{success: true}) }
	if err := check(echo); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*OperationResult){
		"opcode":   func(o *OperationResult) { o.Code = ceph.OSDOpRead },
		"snap":     func(o *OperationResult) { o.Snap = 1 },
		"length":   func(o *OperationResult) { o.Length = 1 },
		"size":     func(o *OperationResult) { o.TruncateSize = 1 },
		"sequence": func(o *OperationResult) { o.TruncateSequence = 1 },
		"budget":   func(o *OperationResult) { o.PayloadLength++ },
	} {
		t.Run(name, func(t *testing.T) {
			bad := echo
			edit(&bad)
			if err := check(bad); err == nil || !strings.Contains(err.Error(), "snapshot listing reply") {
				t.Fatal(err)
			}
		})
	}
	head.Overlap = []cephosd.Extent{{Length: 1}}
	if _, err := DecodeSnapList(encodeSnapList(2, 1, []Clone{head}, 3, nil)); err == nil || !strings.Contains(err.Error(), "head entry") {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		edit func(*Operation)
		want error
	}{
		{func(o *Operation) { o.Length++ }, ErrRequest},
		{func(o *Operation) { o.Snap++ }, ErrRequest},
		{func(o *Operation) { o.Flags = OpFailOK }, cephosd.ErrOperation},
	} {
		bad := op
		tc.edit(&bad)
		if _, err := validateSnapOperation(bad, 4096); !errors.Is(err, tc.want) {
			t.Fatal(err)
		}
	}
}

func TestOmapOutputFields(t *testing.T) {
	op := Operation{Code: ceph.OSDOpOmapGetValuesByKeys, Omap: cephosd.OmapInput{Keys: []string{"b"}, MaxOutputBytes: 64}}
	check := func(data []byte) error {
		return validateOmapReply(op, syntheticOmapReply(t, op, data), outputPolicy{success: true})
	}
	var page wire.Encoder
	page.U32(1)
	page.String("b")
	page.Bytes(nil)
	if err := check(page.Data); err != nil {
		t.Fatal(err)
	}
	const firstKey = 4 + 4 // count and string length
	page.Data[firstKey] = 'a'
	if err := check(page.Data); err == nil || !strings.Contains(err.Error(), "unrequested key") {
		t.Fatal(err)
	}
	if err := check([]byte{0, 0, 0}); err == nil || !strings.Contains(err.Error(), "collection framing") {
		t.Fatal(err)
	}
	if _, err := omapInputBytes(op, 63); !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
	op.Omap.RangeEnd = "b"
	if _, err := omapInputBytes(op, 64); !errors.Is(err, ErrRequest) {
		t.Fatal(err)
	}
	clearOp := Operation{Code: ceph.OSDOpOmapClear}
	good := syntheticOmapReply(t, clearOp, nil)
	if err := validateOmapReply(clearOp, good, outputPolicy{success: true}); err != nil {
		t.Fatal(err)
	}
	for _, extra := range []OperationResult{{Data: []byte{1}}, {PayloadLength: 1}} {
		bad := good
		bad.Data, bad.PayloadLength = extra.Data, extra.PayloadLength
		if err := validateOmapReply(clearOp, bad, outputPolicy{success: true}); err == nil || !strings.Contains(err.Error(), "returned data") {
			t.Fatal(err)
		}
	}
}

func TestFailedOperationOutput(t *testing.T) {
	for _, tc := range []struct {
		name     string
		op       Operation
		validate func(Operation, OperationResult, outputPolicy) error
	}{
		{"watch", watchNativeOperation("notify"), validateWatchReply},
		{"omap", Operation{Code: ceph.OSDOpOmapClear}, validateOmapReply},
		{"snapshots", snapNativeList, validateListSnapsReply},
		{"watchers", Operation{Code: ceph.OSDOpListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 128}}, validateListWatchersReply},
		{"checksum", checksumOperation(), validateChecksumReply},
		{"mapext", mapExtNativeRequest().Operations[0], validateMapExtReply},
		{"sparse", sparseReadNativeRequest().Operations[0], validateSparseReadReply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := tc.op
			echo := OperationResult{Code: op.Code, Offset: op.Offset, Length: op.Length, Result: -1, Watch: cephosd.WatchInput{Cookie: op.Watch.Cookie}, Checksum: ChecksumResult{Type: op.Checksum.Type, ChunkSize: op.Checksum.ChunkSize}}
			if err := tc.validate(op, echo, outputPolicy{}); err != nil {
				t.Fatal(err)
			}
			for name, edit := range map[string]func(*OperationResult){
				"bytes":  func(v *OperationResult) { v.Data = []byte{1} },
				"length": func(v *OperationResult) { v.PayloadLength = 1 },
			} {
				bad := echo
				edit(&bad)
				if err := tc.validate(op, bad, outputPolicy{}); !errors.Is(err, errFailedOutput) {
					t.Fatal(name, err)
				}
			}
		})
	}
}

// Exercise the operation-specific echo checks before the compound reply
// validator can reject a mismatched opcode or an unexpected output.
func TestReplyEchoFields(t *testing.T) {
	for _, tc := range []struct {
		name     string
		op       Operation
		validate func(Operation, OperationResult, outputPolicy) error
	}{
		{"hint", allocHintNativeOperation(allocHintNativeHint), func(op Operation, r OperationResult, _ outputPolicy) error { return validateAllocHintReply(op, r) }},
		{"class", callOp(ClassRead, "abc"), validateClassReply},
		{"xattr", u64XattrOperation(1), validateXattrReply},
		{"snapshots", snapNativeList, validateListSnapsReply},
		{"watchers", Operation{Code: ceph.OSDOpListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 128}}, validateListWatchersReply},
		{"checksum", checksumOperation(), validateChecksumReply},
		{"mapext", mapExtNativeRequest().Operations[0], validateMapExtReply},
		{"sparse", sparseReadNativeRequest().Operations[0], validateSparseReadReply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := tc.op
			echo := OperationResult{Code: op.Code, Flags: op.Flags, Offset: op.Offset, Length: op.Length, Result: -1, AllocHint: op.AllocHint, Checksum: ChecksumResult{Type: op.Checksum.Type, ChunkSize: op.Checksum.ChunkSize}}
			edits := map[string]func(*OperationResult){
				"code":              func(r *OperationResult) { r.Code = ceph.OSDOpStat },
				"offset":            func(r *OperationResult) { r.Offset++ },
				"length":            func(r *OperationResult) { r.Length++ },
				"truncate size":     func(r *OperationResult) { r.TruncateSize++ },
				"truncate sequence": func(r *OperationResult) { r.TruncateSequence++ },
			}
			if tc.name == "hint" || tc.name == "class" || tc.name == "mapext" {
				edits["xattr union"] = func(r *OperationResult) { r.Xattr.NameLength++ }
			}
			if tc.name == "hint" || tc.name == "mapext" {
				edits["class union"] = func(r *OperationResult) { r.Class.InputLength++ }
			}
			switch tc.name {
			case "hint":
				edits["payload"] = func(r *OperationResult) { r.PayloadLength++ }
				edits["bytes"] = func(r *OperationResult) { r.Data = []byte{1} }
			case "class":
				echo.Class = cephosd.ClassResult{ClassLength: uint8(len(op.Class.Class)), MethodLength: uint8(len(op.Class.Method)), InputLength: uint32(len(op.Data))}
				edits["class"] = func(r *OperationResult) { r.Class.ClassLength++ }
				edits["method"] = func(r *OperationResult) { r.Class.MethodLength++ }
				edits["input"] = func(r *OperationResult) { r.Class.InputLength++ }
			case "xattr":
				echo.Xattr = cephosd.XattrResult{NameLength: uint32(len(op.Xattr.Name)), ValueLength: uint32(len(op.Data)), ComparisonMode: op.Xattr.ComparisonMode, ComparisonOp: op.Xattr.ComparisonOp}
				edits["comparison"] = func(r *OperationResult) { r.Xattr.ComparisonOp++ }
				edits["value"] = func(r *OperationResult) { r.Xattr.ValueLength++ }
			case "checksum":
				edits["type"] = func(r *OperationResult) { r.Checksum.Type++ }
				edits["chunk"] = func(r *OperationResult) { r.Checksum.ChunkSize++ }
			case "mapext":
				edits["hint"] = func(r *OperationResult) { r.AllocHint.Flags++ }
				edits["snap"] = func(r *OperationResult) { r.Snap++ }
			}
			if err := tc.validate(op, echo, outputPolicy{}); err != nil {
				t.Fatal(err)
			}
			for name, edit := range edits {
				t.Run(name, func(t *testing.T) {
					bad := echo
					edit(&bad)
					if err := tc.validate(op, bad, outputPolicy{}); err == nil || !strings.Contains(err.Error(), "differs") && !strings.Contains(err.Error(), "changed") {
						t.Fatal(err)
					}
				})
			}
		})
	}
}

func TestReplyExtentBeyondRequest(t *testing.T) {
	for _, op := range []Operation{mapExtNativeRequest().Operations[0], sparseReadNativeRequest().Operations[0]} {
		check := func(offset uint64) error {
			extent := cephosd.Extent{Offset: offset, Length: 1}
			r := OperationResult{Code: op.Code, Offset: op.Offset, Length: op.Length}
			validate := validateMapExtReply
			if op.Code == ceph.OSDOpMapExt {
				r.Data = mapExtBytes(extent)
			} else {
				r.Data = sparseReadBytes([]byte{1}, extent)
				validate = validateSparseReadReply
			}
			r.PayloadLength = uint32(len(r.Data))
			return validate(op, r, outputPolicy{success: true})
		}
		end := op.Offset + op.Length
		if err := check(end - 1); err != nil {
			t.Fatal(err)
		}
		for _, offset := range []uint64{op.Offset - 1, end, end + 1} {
			if err := check(offset); err == nil || !strings.Contains(err.Error(), "range exceeds") {
				t.Fatal(op.Code, offset, err)
			}
		}
	}
}
