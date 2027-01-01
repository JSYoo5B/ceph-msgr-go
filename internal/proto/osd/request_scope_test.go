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

// Test the family preflight directly. Later snapshot or placement checks
// can refuse the same field for an unrelated reason.
func TestRequestScopeFields(t *testing.T) {
	for _, tc := range []struct {
		name  string
		base  Request
		check func(Request) error
	}{
		{"tier", tierOpUnitRequest(ceph.OSDOpTierPromote), ValidateTierRequest},
		{"cache", cacheOpUnitRequest(ceph.OSDOpCacheFlush), func(r Request) error { return ValidateCacheRequest(r, FeatureCachePool) }},
		{"chunk", setChunkUnitRequest(), ValidateSetChunkRequest},
		{"sparse", sparseReadCompoundNativeRequest("librbd-mixed"), ValidateSparseReadCompoundRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.check(tc.base); err != nil {
				t.Fatal(err)
			}
			changes := map[string]func(*Request){
				"sequence":  func(r *Request) { r.SnapSeq = 1 },
				"snapshots": func(r *Request) { r.Snaps = []uint64{1} },
				"order":     func(r *Request) { r.OrderSnap = true },
				"enforce":   func(r *Request) { r.EnforceSnapContext = true },
			}
			if tc.name != "sparse" {
				changes["balance"] = func(r *Request) { r.BalanceReads = true }
				changes["localize"] = func(r *Request) { r.LocalizeReads = true }
				changes["full try"] = func(r *Request) { r.FullTry = true }
				changes["full force"] = func(r *Request) { r.FullForce = true }
			} else {
				changes["directory"] = func(r *Request) { r.ReadSnap = SnapDir }
				head := tc.base
				head.ReadSnap = cephosd.NoSnap
				if err := tc.check(head); err != nil {
					t.Fatal(err)
				}
			}
			for name, change := range changes {
				t.Run(name, func(t *testing.T) {
					r := tc.base
					change(&r)
					if err := tc.check(r); !errors.Is(err, ErrRequest) {
						t.Fatal("scope", err)
					}
				})
			}
		})
	}
}

func TestRequestPlacementAndMode(t *testing.T) {
	r := nativeV8Request("read")
	r.Operations = []Operation{{Code: ceph.OSDOpRead, Length: 1}}
	check := func(r RoutedRequest) error {
		_, err := PrepareRequest(r, v8OracleFeatures, wire.DefaultLimit, 8)
		return err
	}
	if err := check(r); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*RoutedRequest){
		"shard":      func(r *RoutedRequest) { r.Shard = -2 },
		"flush":      func(r *RoutedRequest) { r.Flush = true },
		"map clone":  func(r *RoutedRequest) { r.MapSnapClone = true },
		"objecter":   func(r *RoutedRequest) { r.Objecter = true },
		"read mtime": func(r *RoutedRequest) { r.MTimeNanoseconds = 1 },
		"empty":      func(r *RoutedRequest) { r.Operations = nil },
		"over count": func(r *RoutedRequest) { r.Operations = make([]Operation, MaxOperations+1) },
	} {
		t.Run(name, func(t *testing.T) {
			bad := r
			edit(&bad)
			if err := check(bad); !errors.Is(err, ErrRequest) {
				t.Fatal(err)
			}
		})
	}
}

func TestOperationSizeFields(t *testing.T) {
	for _, tc := range []struct {
		name   string
		op     Operation
		change func(*Operation)
		want   error
	}{
		{"read limit", Operation{Code: ceph.OSDOpRead, Length: 1}, func(o *Operation) { o.Length = 1025 }, wire.ErrLimit},
		{"stat length", Operation{Code: ceph.OSDOpStat}, func(o *Operation) { o.Length = 1 }, ErrRequest},
		{"stat data", Operation{Code: ceph.OSDOpStat}, func(o *Operation) { o.Data = []byte{1} }, ErrRequest},
		{"assert offset", Operation{Code: ceph.OSDOpAssertVersion, Version: 1}, func(o *Operation) { o.Offset = 1 }, ErrRequest},
		{"assert data", Operation{Code: ceph.OSDOpAssertVersion, Version: 1}, func(o *Operation) { o.Data = []byte{1} }, ErrRequest},
		{"compare wrap", Operation{Code: ceph.OSDOpCompareExtent, Length: 1, Data: []byte{1}}, func(o *Operation) { o.Offset = math.MaxUint64 }, ErrRequest},
		{"truncate data", Operation{Code: ceph.OSDOpTruncate}, func(o *Operation) { o.Data = []byte{1} }, ErrRequest},
		{"zero wrap", Operation{Code: ceph.OSDOpZero, Length: 1}, func(o *Operation) { o.Offset = math.MaxUint64 }, ErrRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(op Operation) error { _, err := operationSize(&op, []Operation{op}, 1024, new(uint64)); return err }
			if err := check(tc.op); err != nil {
				t.Fatal(err)
			}
			tc.change(&tc.op)
			if err := check(tc.op); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
	if _, _, err := ValidateOperations(nil, 1024); !errors.Is(err, ErrRequest) {
		t.Fatal(err)
	}
	empty := Operation{Code: ceph.OSDOpCompareExtent}
	if _, err := operationSize(&empty, []Operation{empty}, 1024, new(uint64)); !errors.Is(err, ErrRequest) {
		t.Fatal(err)
	}
}

func TestInactiveOperationFields(t *testing.T) {
	redirect := copyFromOperation(ceph.OSDOpSetRedirect)
	if _, _, err := validateRedirectOperation(redirect, 4096); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*CopyFromInput){
		"flags":    func(c *CopyFromInput) { c.Flags = CopyFromIgnoreOverlay },
		"fadvise":  func(c *CopyFromInput) { c.SourceFadvise = OpFadviseNoCache },
		"sequence": func(c *CopyFromInput) { c.TruncateSequence = 1 },
		"size":     func(c *CopyFromInput) { c.TruncateSize = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			op := redirect
			edit(&op.CopyFrom)
			if _, _, err := validateRedirectOperation(op, 4096); !errors.Is(err, cephosd.ErrOperation) {
				t.Fatal(err)
			}
		})
	}
	for _, change := range []func(*Operation){func(o *Operation) { o.Flags = OpFailOK }, func(o *Operation) { o.CopyFrom.SourceFadvise = OpFailOK }} {
		op := copyFromOperation(ceph.OSDOpCopyFrom)
		if _, _, err := validateCopyFromOperation(op, 4096); err != nil {
			t.Fatal(err)
		}
		change(&op)
		if _, _, err := validateCopyFromOperation(op, 4096); !errors.Is(err, cephosd.ErrOperation) {
			t.Fatal(err)
		}
	}
	for _, change := range []func(*Operation){func(o *Operation) { o.TruncateSize = 1 }, func(o *Operation) { o.TruncateSequence = 1 }} {
		op := setChunkUnitRequest().Operations[0]
		change(&op)
		if _, _, err := validateSetChunkOperation(op, 4096); !errors.Is(err, ErrRequest) {
			t.Fatal(err)
		}
		ops := sparseReadCompoundNativeRequest("librbd-mixed").Operations
		change(&ops[0])
		if err := validateSparseReadCompoundShape(ops); !errors.Is(err, ErrRequest) {
			t.Fatal(err)
		}
	}
}

func TestEnforcedSnapshotOperations(t *testing.T) {
	r := nativeV8Request("snapshot").Request
	r.EnforceSnapContext = true
	if err := ValidateEnforceSnapContext(r, 0); err != nil {
		t.Fatal(err)
	}
	many := make([]Operation, MaxOperations+1)
	for i := range many {
		many[i] = r.Operations[0]
	}
	for name, ops := range map[string][]Operation{"empty": nil, "count": many, "watch": {watchNativeOperation("notify")}} {
		bad := r
		bad.Operations = ops
		if err := ValidateEnforceSnapContext(bad, 0); !errors.Is(err, ErrRequest) {
			t.Fatal(name, err)
		}
	}
}

func TestStandaloneRequestFields(t *testing.T) {
	r := cacheOpUnitRequest(ceph.OSDOpCacheFlush)
	r.Operations = append(r.Operations, r.Operations[0])
	if err := ValidateCacheRequest(r, FeatureCachePool); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal(err)
	}
	watch := watchNativeOperation("notify")
	if _, _, err := validateWatchOperation(watch, 0); err != nil {
		t.Fatal(err)
	}
	watch.Flags = OpFailOK
	if _, _, err := validateWatchOperation(watch, 0); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal(err)
	}
	get := Operation{Code: OpCopyGet, CopyGet: cephosd.CopyGet{MaxBytes: 4096}}
	for name, edit := range map[string]func(*Operation){
		"offset": func(op *Operation) { op.Offset = 1 },
		"length": func(op *Operation) { op.Length = 1 },
		"data":   func(op *Operation) { op.Data = []byte{1} },
	} {
		bad := get
		edit(&bad)
		if _, _, err := ValidateOperations([]Operation{bad}, 8192); !errors.Is(err, cephosd.ErrOperation) {
			t.Fatal(name, err)
		}
	}
}

func TestWatchSnapshotFields(t *testing.T) {
	r := Request{Operations: []Operation{watchNativeOperation("notify")}}
	if _, err := requestSnapshot(r, FlagWrite); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*Request){
		"sequence": func(r *Request) { r.SnapSeq = 1 },
		"order":    func(r *Request) { r.OrderSnap = true },
		"enforce":  func(r *Request) { r.EnforceSnapContext = true },
	} {
		bad := r
		edit(&bad)
		if _, err := requestSnapshot(bad, FlagWrite); !errors.Is(err, ErrRequest) {
			t.Fatal(name, err)
		}
	}
}

func TestRequestFlagModes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		req   Request
		check func(Request, uint64) (uint64, error)
	}{
		{"replica", Request{Operations: []Operation{{Code: ceph.OSDOpRead, Length: 1}}, BalanceReads: true}, requestReplicaFlags},
		{"locks", Request{Operations: []Operation{{Code: ceph.OSDOpRead, Length: 1}}, SkipRWLocks: true}, requestOrderingFlags},
	} {
		if _, err := tc.check(tc.req, FlagRead); err != nil {
			t.Fatal(tc.name, err)
		}
		if _, err := tc.check(tc.req, FlagRead|FlagWrite); !errors.Is(err, ErrRequest) {
			t.Fatal(tc.name, err)
		}
	}
	r := Request{Operations: []Operation{watchNativeOperation("notify")}}
	if _, err := requestFullFlags(r, FlagWrite); err != nil {
		t.Fatal(err)
	}
	r.FullTry = true
	if _, err := requestFullFlags(r, FlagWrite); !errors.Is(err, ErrRequest) {
		t.Fatal(err)
	}
}

func TestOperationAdmissionFields(t *testing.T) {
	class := func(op Operation, n uint32) error { _, _, err := validateClassOperation(op, n); return err }
	xattr := func(op Operation, n uint32) error { _, _, err := validateXattrOperation(op, n); return err }
	watchers := Operation{Code: ceph.OSDOpListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 128}}
	flags := func(op *Operation) { op.Flags = OpFailOK }
	offset := func(op *Operation) { op.Offset++ }
	for _, tc := range []struct {
		name  string
		base  Operation
		check func(Operation, uint32) error
		edit  func(*Operation)
		want  error
	}{
		{"allocation offset", allocHintNativeOperation(allocHintNativeHint), func(op Operation, _ uint32) error { return validateAllocHintOperation(op) }, offset, ErrRequest},
		{"class offset", callOp(ClassRead, "abc"), class, offset, ErrRequest},
		{"class flags", callOp(ClassRead, "abc"), class, func(op *Operation) { op.Flags = OpFadviseNoCache }, cephosd.ErrOperation},
		{"class output", callOp(ClassRead, "abc"), class, func(op *Operation) { op.Class.MaxOutputBytes = 1025 }, wire.ErrLimit},
		{"xattr version", u64XattrOperation(1), xattr, func(op *Operation) { op.Version = 1 }, ErrRequest},
		{"xattr name and value", u64XattrOperation(1), xattr, func(op *Operation) { op.Xattr.Name = strings.Repeat("n", 1017) }, wire.ErrLimit},
		{"xattr output", Operation{Code: ceph.OSDOpGetXattrs, Xattr: XattrInput{MaxOutputBytes: 1024}}, xattr, func(op *Operation) { op.Xattr.MaxOutputBytes++ }, wire.ErrLimit},
		{"watchers length", watchers, validateListWatchersOperation, func(op *Operation) { op.Length++ }, ErrRequest},
		{"watchers flags", watchers, validateListWatchersOperation, flags, cephosd.ErrOperation},
		{"mapext flags", mapExtNativeRequest().Operations[0], validateMapExtOperation, flags, cephosd.ErrOperation},
		{"checksum flags", checksumOperation(), validateChecksumOperation, flags, cephosd.ErrOperation},
		{"sparse flags", sparseReadNativeRequest().Operations[0], validateSparseReadOperation, flags, cephosd.ErrOperation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.check(tc.base, 1024); err != nil {
				t.Fatal(err)
			}
			bad := tc.base
			tc.edit(&bad)
			if err := tc.check(bad, 1024); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
	op := checksumOperation()
	op.Checksum.ChunkSize = 0
	op.Length = 1024
	if err := validateChecksumOperation(op, 1024); err != nil {
		t.Fatal(err)
	}
	op.Length++
	if err := validateChecksumOperation(op, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
}

func TestCopyVectorShape(t *testing.T) {
	redirect := copyFromOperation(ceph.OSDOpSetRedirect)
	attr := Operation{Code: ceph.OSDOpSetXattr, Xattr: XattrInput{Name: "key"}}
	if !copyFromVectorAllowed([]Operation{redirect}) || !copyFromVectorAllowed([]Operation{copyFromOperation(ceph.OSDOpCopyFrom), attr}) {
		t.Fatal("valid copy vector refused")
	}
	for name, ops := range map[string][]Operation{"empty": nil, "no copy": {attr}, "redirect suffix": {redirect, attr}} {
		if copyFromVectorAllowed(ops) {
			t.Fatal(name)
		}
	}
	assert := Operation{Code: ceph.OSDOpAssertVersion, Version: 1}
	get := Operation{Code: OpCopyGet, CopyGet: cephosd.CopyGet{MaxBytes: 4096}}
	if _, err := operationSize(&get, []Operation{assert, get}, 8192, new(uint64)); err != nil {
		t.Fatal(err)
	}
	if _, err := operationSize(&get, []Operation{assert, assert, get}, 8192, new(uint64)); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal(err)
	}
}
