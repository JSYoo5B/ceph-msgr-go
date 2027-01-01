package osd

import (
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestOperationVariantOwnership(t *testing.T) {
	variants := map[variant]func(*Operation){
		fieldOmap:         func(o *Operation) { o.Omap.MaxEntries = 1 },
		fieldXattr:        func(o *Operation) { o.Xattr.Name = "x" },
		fieldClass:        func(o *Operation) { o.Class.Class = "x" },
		fieldAllocHint:    func(o *Operation) { o.AllocHint.Flags = 1 },
		fieldChecksum:     func(o *Operation) { o.Checksum.Seed = 1 },
		fieldWatch:        func(o *Operation) { o.Watch.Cookie = 1 },
		fieldSparseRead:   func(o *Operation) { o.SparseRead.MaxOutputBytes = 1 },
		fieldMapExt:       func(o *Operation) { o.MapExt.MaxOutputBytes = 1 },
		fieldListWatchers: func(o *Operation) { o.ListWatchers.MaxOutputBytes = 1 },
		fieldListSnaps:    func(o *Operation) { o.ListSnaps.MaxOutputBytes = 1 },
		fieldCopyGet:      func(o *Operation) { o.CopyGet.MaxBytes = 1 },
		fieldCopyFrom:     func(o *Operation) { o.CopyFrom.Version = 1 },
		fieldSetChunk:     func(o *Operation) { o.SetChunk.SourceLength = 1 },
		fieldVersion:      func(o *Operation) { o.Version = 1 },
		fieldSnap:         func(o *Operation) { o.Snap = 1 },
	}
	for code, rule := range operationRules {
		for field, set := range variants {
			op := Operation{Code: code}
			set(&op)
			if op.fields() != field {
				t.Fatalf("field %#x missing", field)
			}
			if field == rule.owns {
				continue
			}
			if _, _, err := ValidateOperations([]Operation{op}, 4096); !errors.Is(err, ErrRequest) {
				t.Errorf("code %#x field %#x: %v", code, field, err)
			}
		}
	}
}

// Every object operation needs a concrete request. A new table entry must
// exercise validation, the declared and actual input sizes and reply checks.
func TestRegisteredOperationContracts(t *testing.T) {
	examples := []Operation{
		checksumOperation(), snapNativeList, {Code: ceph.OSDOpRollback, Snap: 1},
		{Code: OpCopyGet, CopyGet: cephosd.CopyGet{MaxBytes: 4096}},
		copyFromOperation(ceph.OSDOpCopyFrom), copyFromOperation(ceph.OSDOpCopyFrom2), copyFromOperation(ceph.OSDOpSetRedirect),
		setChunkUnitRequest().Operations[0],
	}
	for _, code := range []uint16{ceph.OSDOpCacheFlush, ceph.OSDOpCacheTryFlush, ceph.OSDOpCacheEvict, ceph.OSDOpCachePin, ceph.OSDOpCacheUnpin,
		ceph.OSDOpTierPromote, ceph.OSDOpTierEvict, ceph.OSDOpTierFlush, ceph.OSDOpUnsetManifest, ceph.OSDOpIsdirty, ceph.OSDOpUndirty} {
		examples = append(examples, Operation{Code: code})
	}
	for _, r := range nativeV6OperationRequests() {
		examples = append(examples, r.Operations...)
	}
	seen := make(map[uint16]bool)
	for _, op := range examples {
		ops := []Operation{op}
		_, size, err := prepareOperations(&ops, wire.DefaultLimit)
		if err != nil {
			t.Errorf("validate %#x: %v", op.Code, err)
			continue
		}
		seen[op.Code] = true
		var e wire.Encoder
		if err := encodeOperations(&e, ops, wire.DefaultLimit); err != nil {
			t.Fatal(err)
		}
		data := appendOperationData(nil, ops)
		const countSize, payloadLengthSize = 2, 4
		if len(e.Data) != countSize+opWireSize || binary.LittleEndian.Uint16(e.Data) != 1 ||
			binary.LittleEndian.Uint16(e.Data[countSize:]) != op.Code ||
			uint64(binary.LittleEndian.Uint32(e.Data[len(e.Data)-payloadLengthSize:])) != size || uint64(len(data)) != size {
			t.Errorf("operation %#x has inconsistent input, size %d, data %d, front %x", op.Code, size, len(data), e.Data)
		}
		budget, err := operationReplyBudget(wire.DefaultLimit, 0, ops)
		if err != nil {
			t.Errorf("budget %#x: %v", op.Code, err)
		}
		switch op.Code {
		case OpCopyGet, ceph.OSDOpStat, ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs,
			ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues, ceph.OSDOpOmapGetHeader, ceph.OSDOpOmapGetValuesByKeys,
			ceph.OSDOpCall, ceph.OSDOpNotify, ceph.OSDOpIsdirty, ceph.OSDOpSparseRead, ceph.OSDOpMapExt,
			ceph.OSDOpChecksum, ceph.OSDOpListWatchers, ceph.OSDOpListSnaps:
			if budget == 0 {
				t.Errorf("missing reply budget for %#x", op.Code)
			}
		case ceph.OSDOpRead:
			if budget != op.Length {
				t.Errorf("read budget %d, want %d", budget, op.Length)
			}
		default:
			if budget != 0 {
				t.Errorf("unexpected budget %d for %#x", budget, op.Code)
			}
		}
		result := OperationResult{Code: op.Code, Flags: op.Flags, PayloadLength: 1, Data: []byte{1}}
		if err := validateReplyOutput(op, result, outputPolicy{}); !errors.Is(err, errFailedOutput) {
			t.Errorf("failed %#x accepted output: %v", op.Code, err)
		}
	}
	for code := range operationRules {
		switch code {
		case ceph.OSDOpPGNLS, ceph.OSDOpPGNLSFilter, ceph.OSDOpScrubList:
			// PG requests have their own encoders and reply validators.
			if _, _, err := ValidateOperations([]Operation{{Code: code}}, wire.DefaultLimit); !errors.Is(err, cephosd.ErrOperation) {
				t.Errorf("PG opcode %#x escaped into object path: %v", code, err)
			}
		default:
			if !seen[code] {
				t.Errorf("missing object operation contract for %#x", code)
			}
		}
	}
}

// Fields of a different union must not be accepted as the operation's
// successful echo. Keep each mutation independent of the output checks.
func TestOperationReplyUnionFields(t *testing.T) {
	copyOp := copyFromOperation(ceph.OSDOpCopyFrom)
	copyEcho := CopyFromResult{Snap: cephosd.NoSnap, Version: copyOp.CopyFrom.Version}
	rollback := Operation{Code: ceph.OSDOpRollback, Snap: 4}
	watch := watchNativeOperation("register")
	same := Operation{Code: ceph.OSDOpWriteSame, Offset: 8, Length: 12, Data: []byte("abcd")}
	for _, tc := range []struct {
		name   string
		op     Operation
		echo   OperationResult
		reason string
	}{
		{"write same", same, OperationResult{Code: same.Code, Offset: 8, Length: 12, WriteSamePatternLength: 4}, "writesame reply differs"},
		{"copy", copyOp, OperationResult{Code: copyOp.Code, CopyFrom: copyEcho}, "copy-from reply differs"},
		{"rollback", rollback, OperationResult{Code: rollback.Code, Snap: rollback.Snap}, "rollback reply differs"},
		{"watch", watch, OperationResult{Code: watch.Code, Watch: watch.Watch}, "watch operation reply differs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(o OperationResult) error { return validateReplyOutput(tc.op, o, outputPolicy{success: true}) }
			if err := check(tc.echo); err != nil {
				t.Fatal(err)
			}
			changes := map[string]func(*OperationResult){
				"opcode":            func(o *OperationResult) { o.Code = ceph.OSDOpRead },
				"offset":            func(o *OperationResult) { o.Offset++ },
				"length":            func(o *OperationResult) { o.Length++ },
				"truncate size":     func(o *OperationResult) { o.TruncateSize++ },
				"truncate sequence": func(o *OperationResult) { o.TruncateSequence++ },
			}
			if tc.op.Code != ceph.OSDOpWatch {
				changes["xattr"] = func(o *OperationResult) { o.Xattr.NameLength = 1 }
				changes["class"] = func(o *OperationResult) { o.Class.ClassLength = 1 }
				changes["allocation"] = func(o *OperationResult) { o.AllocHint.Flags = 1 }
				changes["output"] = func(o *OperationResult) { o.Data = []byte{1} }
				changes["payload"] = func(o *OperationResult) { o.PayloadLength = 1 }
			}
			if tc.op.Code == ceph.OSDOpCopyFrom || tc.op.Code == ceph.OSDOpWriteSame {
				changes["checksum"] = func(o *OperationResult) { o.Checksum.Type = 1 }
				changes["snapshot"] = func(o *OperationResult) { o.Snap = 1 }
				changes["pattern"] = func(o *OperationResult) { o.WriteSamePatternLength++ }
			}
			for name, change := range changes {
				t.Run(name, func(t *testing.T) {
					bad := tc.echo
					change(&bad)
					if err := check(bad); err == nil || !strings.Contains(err.Error(), tc.reason) {
						t.Fatal(err)
					}
				})
			}
		})
	}
}
