package osd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func compoundSparse(offset, length uint64) Operation {
	return Operation{Code: ceph.OSDOpSparseRead, Offset: offset, Length: length, SparseRead: SparseReadInput{MaxOutputBytes: 4096}}
}

func compoundRead(offset, length uint64) Operation {
	return Operation{Code: ceph.OSDOpRead, Offset: offset, Length: length}
}

// The admitted inventory mirrors the native request layouts; the encoder
// tests below compare them byte for byte with the fresh native vectors.
func sparseReadCompoundAdmitted() map[string][]Operation {
	hinted := func(op Operation, flags uint32) Operation { op.Flags = flags; return op }
	maximum := make([]Operation, MaxOperations)
	for i := range maximum {
		maximum[i] = compoundSparse(uint64(i)*16, 16)
		if i%2 == 1 {
			maximum[i] = compoundRead(uint64(i)*16, 16)
		}
	}
	return map[string][]Operation{
		"librbd-mixed": {compoundSparse(0, 0x10000), compoundRead(0x10000, 0x1000), hinted(compoundSparse(0x11000, 0x20000), OpFadviseSequential)},
		"read-first":   {compoundRead(0, 512), compoundSparse(4096, 8192)},
		"sparse-pair":  {compoundSparse(0, 4096), compoundSparse(8192, 4096)},
		"fadvise-each": {hinted(compoundSparse(0, 4096), OpFadviseRandom), hinted(compoundRead(4096, 4096), OpFadviseNoCache), hinted(compoundSparse(8192, 4096), OpFadviseDontNeed), hinted(compoundRead(12288, 16), OpFadviseWillNeed)},
		"eof-layout":   {compoundSparse(0x100000, 4096), compoundRead(0, 16), compoundSparse(16, 0x100000)},
		"overlapping":  {compoundSparse(0, 64), compoundSparse(0, 64), compoundRead(0, 64)},
		"maximum":      maximum,
	}
}

func sparseReadCompoundRequest(ops []Operation) Request {
	return Request{MapEpoch: 11, Locator: cephosd.Locator{Pool: 7, Hash: -1}, Object: "object", Operations: ops}
}

func TestSparseReadCompoundAdmittedAcrossEncoders(t *testing.T) {
	for name, ops := range sparseReadCompoundAdmitted() {
		flags, input, err := ValidateOperations(ops, wire.DefaultLimit)
		if err != nil || flags != FlagRead || input != 0 {
			t.Fatal("reviewed SPARSE_READ/READ compound refused", name, flags, input, err)
		}
		for version, encode := range requestEncoders() {
			m, err := encode(sparseReadCompoundRequest(ops))
			if err != nil || m.Type != ceph.OSDOpMessage || len(m.Front) == 0 || len(m.Data) != 0 || len(m.Middle) != 0 {
				t.Fatal("reviewed compound did not encode", name, version, err)
			}
		}
	}
}

func TestSparseReadCompoundStillRefusedShapes(t *testing.T) {
	sparse := compoundSparse(0, 64)
	others := map[string]Operation{
		"stat":          {Code: ceph.OSDOpStat},
		"assert":        {Code: ceph.OSDOpAssertVersion, Version: 9},
		"cmpext":        {Code: ceph.OSDOpCompareExtent, Length: 1, Data: []byte{1}},
		"getxattr":      {Code: ceph.OSDOpGetXattr, Xattr: XattrInput{Name: "a", MaxOutputBytes: 64}},
		"cmpxattr":      {Code: ceph.OSDOpCompareXattr, Data: []byte{1}, Xattr: XattrInput{Name: "a", ComparisonOp: 1, ComparisonMode: 1}},
		"omap-header":   {Code: ceph.OSDOpOmapGetHeader, Omap: cephosd.OmapInput{MaxOutputBytes: 64}},
		"checksum":      {Code: ceph.OSDOpChecksum, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumCRC32C}},
		"mapext":        {Code: ceph.OSDOpMapExt, Length: 8, MapExt: MapExtInput{MaxOutputBytes: 64}},
		"write":         {Code: ceph.OSDOpWrite, Length: 1, Data: []byte{1}},
		"writefull":     {Code: ceph.OSDOpWriteFull, Length: 1, Data: []byte{1}},
		"zero":          {Code: ceph.OSDOpZero, Length: 1},
		"truncate":      {Code: ceph.OSDOpTruncate},
		"setxattr":      {Code: ceph.OSDOpSetXattr, Data: []byte{1}, Xattr: XattrInput{Name: "a"}},
		"call-read":     {Code: ceph.OSDOpCall, Class: ClassInput{Class: "lock", Method: "get_info", Mode: ClassRead, MaxOutputBytes: 64}},
		"isdirty":       {Code: ceph.OSDOpIsdirty},
		"list-watchers": {Code: ceph.OSDOpListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 64}},
	}
	for name, other := range others {
		for _, ops := range [][]Operation{{sparse, other}, {other, sparse}, {compoundRead(0, 8), sparse, other}} {
			if _, _, err := ValidateOperations(ops, wire.DefaultLimit); !errors.Is(err, cephosd.ErrOperation) {
				t.Fatal("unreviewed SPARSE_READ companion admitted", name)
			}
			for version, encode := range requestEncoders() {
				m, err := encode(sparseReadCompoundRequest(ops))
				if !errors.Is(err, cephosd.ErrOperation) || m.Type != 0 || len(m.Front) != 0 || len(m.Data) != 0 {
					t.Fatal("unreviewed SPARSE_READ companion encoded", name, version, err)
				}
			}
		}
	}
	// MAPEXT has no native compound caller and stays standalone.
	mapext := others["mapext"]
	for _, ops := range [][]Operation{{mapext, compoundRead(0, 8)}, {compoundRead(0, 8), mapext}, {mapext, mapext}} {
		if _, _, err := ValidateOperations(ops, wire.DefaultLimit); !errors.Is(err, cephosd.ErrOperation) {
			t.Fatal("MAPEXT compound admitted", err)
		}
	}
	refused := map[string]struct {
		ops  []Operation
		want error
	}{
		"failok-sparse":   {[]Operation{{Code: ceph.OSDOpSparseRead, Length: 8, Flags: OpFailOK, SparseRead: SparseReadInput{MaxOutputBytes: 64}}, compoundRead(0, 8)}, cephosd.ErrOperation},
		"failok-read":     {[]Operation{sparse, {Code: ceph.OSDOpRead, Length: 8, Flags: OpFailOK}}, cephosd.ErrOperation},
		"unknown-flag":    {[]Operation{sparse, {Code: ceph.OSDOpRead, Length: 8, Flags: 0x80}}, cephosd.ErrOperation},
		"exclusive":       {[]Operation{sparse, {Code: ceph.OSDOpRead, Length: 8, Flags: OpExclusive}}, cephosd.ErrOperation},
		"read-truncate":   {[]Operation{sparse, {Code: ceph.OSDOpRead, Length: 8, TruncateSize: 4, TruncateSequence: 2}}, ErrRequest},
		"sparse-truncate": {[]Operation{{Code: ceph.OSDOpSparseRead, Length: 8, TruncateSize: 4, TruncateSequence: 2, SparseRead: SparseReadInput{MaxOutputBytes: 64}}, compoundRead(0, 8)}, ErrRequest},
		"zero-length":     {[]Operation{{Code: ceph.OSDOpSparseRead, SparseRead: SparseReadInput{MaxOutputBytes: 64}}, compoundRead(0, 8)}, ErrRequest},
		"small-budget":    {[]Operation{{Code: ceph.OSDOpSparseRead, Length: 8, SparseRead: SparseReadInput{MaxOutputBytes: 7}}, compoundRead(0, 8)}, wire.ErrLimit},
		"overflow":        {[]Operation{{Code: ceph.OSDOpSparseRead, Offset: math.MaxUint64, Length: 8, SparseRead: SparseReadInput{MaxOutputBytes: 64}}, compoundRead(0, 8)}, ErrRequest},
		"read-input":      {[]Operation{sparse, {Code: ceph.OSDOpRead, Length: 1, Data: []byte{1}}}, ErrRequest},
		"over-maximum":    {append(make([]Operation, 0, MaxOperations+1), sparseReadCompoundAdmitted()["maximum"]...), ErrRequest},
	}
	refused["over-maximum"] = struct {
		ops  []Operation
		want error
	}{append(refused["over-maximum"].ops, sparse), ErrRequest}
	for name, tc := range refused {
		if _, _, err := ValidateOperations(tc.ops, wire.DefaultLimit); !errors.Is(err, tc.want) {
			t.Fatal("refused compound shape changed", name, err)
		}
		for version, encode := range requestEncoders() {
			if m, err := encode(sparseReadCompoundRequest(tc.ops)); !errors.Is(err, tc.want) || len(m.Front) != 0 {
				t.Fatal("refused compound shape encoded", name, version, err)
			}
		}
	}
}

func TestSparseReadCompoundAggregateBudgets(t *testing.T) {
	ops := []Operation{{Code: ceph.OSDOpSparseRead, Length: 60, SparseRead: SparseReadInput{MaxOutputBytes: 30}}, compoundRead(0, 40)}
	if _, _, err := ValidateOperations(ops, 100); err != nil {
		t.Fatal("exact logical work bound refused", err)
	}
	ops[1].Length = 41
	if _, _, err := ValidateOperations(ops, 100); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("aggregate logical work bound ignored", err)
	}
	ops = []Operation{{Code: ceph.OSDOpSparseRead, Length: 8, SparseRead: SparseReadInput{MaxOutputBytes: 70}}, {Code: ceph.OSDOpSparseRead, Length: 8, SparseRead: SparseReadInput{MaxOutputBytes: 30}}}
	if _, _, err := ValidateOperations(ops, 100); err != nil {
		t.Fatal("exact output budget refused", err)
	}
	ops[1].SparseRead.MaxOutputBytes = 31
	if _, _, err := ValidateOperations(ops, 100); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("aggregate output budget ignored", err)
	}
	// Each output budget also enters the enclosing reply-frame budget.
	many := make([]Operation, 16)
	for i := range many {
		many[i] = Operation{Code: ceph.OSDOpSparseRead, Length: 1, SparseRead: SparseReadInput{MaxOutputBytes: 56}}
	}
	if _, _, err := ValidateOperations(many, 1000); err != nil {
		t.Fatal("request-side bound refused", err)
	}
	for version, encode := range map[string]func(Request, uint32) (message.Message, error){
		"v6": func(r Request, n uint32) (message.Message, error) { return EncodeRequest(r, oracleFeatures, n) },
		"v8": func(r Request, n uint32) (message.Message, error) {
			return EncodeRequestV8(RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 1}, Shard: -1}, v8OracleFeatures, n)
		},
	} {
		if _, err := encode(sparseReadCompoundRequest(many), 1000); !errors.Is(err, wire.ErrLimit) {
			t.Fatal("aggregate reply budget ignored", version, err)
		}
	}
}

func TestSparseReadCompoundRequestScope(t *testing.T) {
	ops := sparseReadCompoundAdmitted()["read-first"]
	for name, edit := range map[string]func(*Request){
		"snapdir":   func(r *Request) { r.ReadSnap = SnapDir },
		"snapc":     func(r *Request) { r.ReadSnap, r.SnapSeq, r.Snaps = 3, 3, []uint64{3} },
		"ordersnap": func(r *Request) { r.ReadSnap, r.OrderSnap = 3, true },
		"snapretry": func(r *Request) { r.ReadSnap, r.RetryAttempt = 3, 1 },
		"resubmit":  func(r *Request) { r.RetryAttempt = 1 },
		"balretry":  func(r *Request) { r.BalanceReads, r.RetryAttempt = true, 1 },
		"locsnapdr": func(r *Request) { r.LocalizeReads, r.ReadSnap = true, SnapDir },
		"balsnapc":  func(r *Request) { r.BalanceReads, r.ReadSnap, r.SnapSeq, r.Snaps = true, 3, 3, []uint64{3} },
		"balcache":  func(r *Request) { r.BalanceReads, r.IgnoreCache = true, true },
		"enforce":   func(r *Request) { r.EnforceSnapContext = true },
		"ignorecch": func(r *Request) { r.IgnoreCache = true },
	} {
		r := sparseReadCompoundRequest(ops)
		edit(&r)
		for version, encode := range requestEncoders() {
			want := ErrRequest
			if r.IgnoreCache {
				want = ErrFeatures
			}
			if m, err := encode(r); !errors.Is(err, want) || len(m.Front) != 0 {
				t.Fatal("compound scope extension", name, version, err)
			}
		}
	}
	head := sparseReadCompoundRequest(ops)
	head.ReadSnap = cephosd.NoSnap
	if _, err := EncodeRequest(head, oracleFeatures, wire.DefaultLimit); err != nil {
		t.Fatal("explicit head refused", err)
	}
	if _, err := EncodeRequestV8(RoutedRequest{Request: sparseReadCompoundRequest(ops), PG: PG{Pool: 7, Seed: 1}, Shard: 0}, v8OracleFeatures, wire.DefaultLimit); !errors.Is(err, ErrRequest) {
		t.Fatal("compound EC shard admitted", err)
	}
	if _, err := EncodeRequestV9(RoutedRequest{Request: sparseReadCompoundRequest(ops), PG: PG{Pool: 7, Seed: 1}, Shard: 2}, v9UnitFeatures, wire.DefaultLimit); !errors.Is(err, ErrRequest) {
		t.Fatal("v9 compound EC shard admitted", err)
	}
}

// requestFlagWord reads the request flags of an encoded MOSDOp front: after
// the v6 pg_t and raw hash, or after the v8/v9 spg_t, raw hash, epoch and
// incarnation, as the native vector tests read them.
func requestFlagWord(t *testing.T, version string, m message.Message) uint32 {
	t.Helper()
	offset := 32
	if version == "v6" {
		offset = 8
	}
	if len(m.Front) < offset+4 {
		t.Fatal("encoded front too short for its flag word", version)
	}
	return binary.LittleEndian.Uint32(m.Front[offset:])
}

// Every admitted layout, at the head and at a read snap, may carry
// BALANCE_READS or LOCALIZE_READS, as librbd sends its object read under a
// replica-read policy; the flag reaches the request flag word on every
// encoder beside READ, and no other bit changes.
func TestSparseReadCompoundReplicaReadFlags(t *testing.T) {
	for name, ops := range sparseReadCompoundAdmitted() {
		for _, snap := range []uint64{0, cephosd.NoSnap, 3, cephosd.MaxSnap} {
			plain := sparseReadCompoundRequest(ops)
			plain.ReadSnap = snap
			for flagName, edit := range map[string]func(*Request){
				"balance":  func(r *Request) { r.BalanceReads = true },
				"localize": func(r *Request) { r.LocalizeReads = true },
				"both":     func(r *Request) { r.BalanceReads, r.LocalizeReads = true, true },
			} {
				want := map[string]uint32{"balance": uint32(FlagBalanceReads), "localize": uint32(FlagLocalizeReads), "both": uint32(FlagBalanceReads | FlagLocalizeReads)}[flagName]
				r := plain
				edit(&r)
				for version, encode := range requestEncoders() {
					base, err := encode(plain)
					if err != nil {
						t.Fatal("admitted compound refused", name, snap, version, err)
					}
					m, err := encode(r)
					if err != nil || len(m.Data) != 0 || len(m.Middle) != 0 {
						t.Fatal("replica-read compound refused", name, snap, flagName, version, err)
					}
					got, before := requestFlagWord(t, version, m), requestFlagWord(t, version, base)
					if before&uint32(FlagRead) == 0 || before&uint32(FlagBalanceReads|FlagLocalizeReads) != 0 || got != before|want {
						t.Fatalf("%s snap %d %s %s: flag word %#x, without the flag %#x", name, snap, flagName, version, got, before)
					}
					if len(m.Front) != len(base.Front) {
						t.Fatal("a replica flag changed more than the flag word", name, version)
					}
				}
			}
		}
	}
}

// The replica flags do not widen the compound's opcode or operation-flag
// scope: every refused companion and FAILOK stays refused with either flag.
func TestSparseReadCompoundReplicaReadKeepsRefusals(t *testing.T) {
	sparse := compoundSparse(0, 64)
	for name, ops := range map[string][]Operation{
		"mapext":      {{Code: ceph.OSDOpMapExt, Length: 8, MapExt: MapExtInput{MaxOutputBytes: 64}}, compoundRead(0, 8)},
		"sparse-map":  {sparse, {Code: ceph.OSDOpMapExt, Length: 8, MapExt: MapExtInput{MaxOutputBytes: 64}}},
		"stat":        {sparse, {Code: ceph.OSDOpStat}},
		"checksum":    {sparse, {Code: ceph.OSDOpChecksum, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumCRC32C}}},
		"isdirty":     {sparse, {Code: ceph.OSDOpIsdirty}},
		"undirty":     {sparse, {Code: ceph.OSDOpUndirty}},
		"getxattr":    {sparse, {Code: ceph.OSDOpGetXattr, Xattr: XattrInput{Name: "a", MaxOutputBytes: 64}}},
		"write":       {sparse, {Code: ceph.OSDOpWrite, Length: 1, Data: []byte{1}}},
		"failok":      {{Code: ceph.OSDOpSparseRead, Length: 8, Flags: OpFailOK, SparseRead: SparseReadInput{MaxOutputBytes: 64}}, compoundRead(0, 8)},
		"read-trunc":  {sparse, {Code: ceph.OSDOpRead, Length: 8, TruncateSize: 4, TruncateSequence: 2}},
		"exclusive":   {sparse, {Code: ceph.OSDOpRead, Length: 8, Flags: OpExclusive}},
		"read-failok": {sparse, {Code: ceph.OSDOpRead, Length: 8, Flags: OpFailOK}},
	} {
		for _, snap := range []uint64{0, 3} {
			for _, edit := range []func(*Request){
				func(r *Request) { r.BalanceReads = true },
				func(r *Request) { r.LocalizeReads = true },
			} {
				r := sparseReadCompoundRequest(ops)
				r.ReadSnap = snap
				edit(&r)
				for version, encode := range requestEncoders() {
					want := cephosd.ErrOperation
					if name == "read-trunc" {
						want = ErrRequest
					}
					if m, err := encode(r); !errors.Is(err, want) || m.Type != 0 || len(m.Front) != 0 {
						t.Fatal("replica flag admitted a refused compound", name, snap, version, err)
					}
				}
			}
		}
	}
}

func sparseReadCompoundData(extents []cephosd.Extent, data []byte) []byte {
	e := wire.Encoder{}
	e.U32(uint32(len(extents)))
	for _, x := range extents {
		e.U64(x.Offset)
		e.U64(x.Length)
	}
	e.U32(uint32(len(data)))
	return append(e.Data, data...)
}

// A successful reply: SPARSE_READ ops return one extent covering their first
// four bytes; READ ops return their full length.
func sparseReadCompoundReply(ops []Operation) Reply {
	r := Reply{Operations: make([]OperationResult, len(ops))}
	for i, op := range ops {
		got := OperationResult{Code: op.Code, Flags: op.Flags, Offset: op.Offset, Length: op.Length}
		switch op.Code {
		case ceph.OSDOpSparseRead:
			got.Length = 4
			got.Data = sparseReadCompoundData([]cephosd.Extent{{Offset: op.Offset, Length: 4}}, []byte{0, 255, 'A', '\n'})
		case ceph.OSDOpRead:
			got.Data = bytes.Repeat([]byte{0x80}, int(op.Length))
		}
		got.PayloadLength = uint32(len(got.Data))
		r.Operations[i] = got
	}
	return r
}

func TestSparseReadCompoundReplySuccessPrefixAndAmbiguity(t *testing.T) {
	ops := []Operation{compoundSparse(0, 64), compoundRead(64, 8), compoundSparse(128, 64), compoundRead(0, 4)}
	ok := sparseReadCompoundReply(ops)
	if err := validateSparseReadCompoundReply(ops, ok); err != nil || SparseReadCompoundPrefix(ok) != 4 {
		t.Fatal("valid compound reply refused", err)
	}
	// EOF: an empty map/buffer and a short READ are successful outputs.
	eof := sparseReadCompoundReply(ops)
	eof.Operations[2].Length, eof.Operations[2].Data = 0, sparseReadCompoundData(nil, nil)
	eof.Operations[2].PayloadLength = uint32(len(eof.Operations[2].Data))
	eof.Operations[1].Length, eof.Operations[1].Data, eof.Operations[1].PayloadLength = 0, nil, 0
	if err := validateSparseReadCompoundReply(ops, eof); err != nil {
		t.Fatal("EOF compound outputs refused", err)
	}
	failed := sparseReadCompoundReply(ops)
	failed.Result, failed.Operations[2].Result = -5, -5
	failed.Operations[2].Length, failed.Operations[2].Data, failed.Operations[2].PayloadLength = 64, nil, 0
	failed.Operations[3].Data, failed.Operations[3].PayloadLength = nil, 0
	if err := validateSparseReadCompoundReply(ops, failed); err != nil || SparseReadCompoundPrefix(failed) != 2 {
		t.Fatal("completed prefix before a signed error refused", err)
	}
	copyReply := func(r Reply) Reply { r.Operations = append([]OperationResult(nil), r.Operations...); return r }
	for name, edit := range map[string]func(*Reply){
		"aggregate":        func(r *Reply) { r.Result = -22 },
		"success-negative": func(r *Reply) { r.Result = 0 },
		"suffix-output":    func(r *Reply) { r.Operations[3].Data, r.Operations[3].PayloadLength = []byte{1}, 1 },
		"suffix-result":    func(r *Reply) { r.Operations[3].Result = 1 },
		"suffix-union":     func(r *Reply) { r.Operations[3].Length = 2 },
		"terminal-output": func(r *Reply) {
			r.Operations[2].Data, r.Operations[2].PayloadLength = []byte{0, 0, 0, 0, 0, 0, 0, 0}, 8
		},
		"terminal-length":    func(r *Reply) { r.Operations[2].Length = 4 },
		"prefix-budget":      func(r *Reply) { r.Operations[0].Data = append(r.Operations[0].Data, make([]byte, 4096)...) },
		"prefix-read-long":   func(r *Reply) { r.Operations[1].Data, r.Operations[1].PayloadLength = make([]byte, 9), 9 },
		"prefix-read-length": func(r *Reply) { r.Operations[1].Length = 7 },
		"prefix-sparse-range": func(r *Reply) {
			r.Operations[0].Data = sparseReadCompoundData([]cephosd.Extent{{Offset: 62, Length: 4}}, []byte{1, 2, 3, 4})
		},
		"prefix-failok": func(r *Reply) {
			r.Operations[0].Flags |= OpFailOK
		},
		"code": func(r *Reply) { r.Operations[1].Code = ceph.OSDOpStat },
	} {
		t.Run(name, func(t *testing.T) {
			bad := copyReply(failed)
			edit(&bad)
			for i := range bad.Operations {
				if name == "prefix-budget" || name == "prefix-sparse-range" {
					bad.Operations[i].PayloadLength = uint32(len(bad.Operations[i].Data))
				}
			}
			if err := validateSparseReadCompoundReply(ops, bad); err == nil {
				t.Fatal("contradictory compound reply accepted")
			}
		})
	}
	// A missing object fails admission before any operation runs: all-zero
	// per-op results and no output stay ambiguous, never a completed prefix.
	missing := copyReply(failed)
	missing.Result = -2
	for i, op := range ops {
		missing.Operations[i] = OperationResult{Code: op.Code, Offset: op.Offset, Length: op.Length}
	}
	if err := validateSparseReadCompoundReply(ops, missing); err != nil || SparseReadCompoundPrefix(missing) != 0 {
		t.Fatal("missing-object ambiguity lost", err)
	}
	missing.Operations[0] = ok.Operations[0]
	if err := validateSparseReadCompoundReply(ops, missing); err == nil {
		t.Fatal("error without terminal operation claimed processed output")
	}
	// A failed READ zeroes its length but may keep bounded bytes it read.
	readFail := sparseReadCompoundReply(ops)
	readFail.Result, readFail.Operations[1].Result, readFail.Operations[1].Length = -5, -5, 0
	readFail.Operations[2] = OperationResult{Code: ceph.OSDOpSparseRead, Offset: 128, Length: 64}
	readFail.Operations[3] = OperationResult{Code: ceph.OSDOpRead, Offset: 0, Length: 4}
	if err := validateSparseReadCompoundReply(ops, readFail); err != nil {
		t.Fatal("bounded failing-read output rejected", err)
	}
	if err := validateSparseReadCompoundReply(ops[:1], sparseReadCompoundReply(ops[:1])); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("standalone vector routed through compound validator", err)
	}
}

// TestSparseReadCompoundSnapshotScope admits the compound at every read snap a
// pool can allocate, as librbd sends it at its read snap, and transmits that
// id as the hobject snap on every encoder. The standalone SPARSE_READ policy
// is unchanged.
func TestSparseReadCompoundSnapshotScope(t *testing.T) {
	for _, shape := range []string{"librbd-mixed", "read-first", "sparse-pair", "fadvise-each", "eof-layout"} {
		ops := sparseReadCompoundAdmitted()[shape]
		for _, snap := range []uint64{1, 3, cephosd.MaxSnap} {
			r := sparseReadCompoundRequest(ops)
			r.ReadSnap = snap
			if err := ValidateSparseReadCompoundRequest(r); err != nil {
				t.Fatal("snapshot compound refused", shape, snap, err)
			}
			for version, encode := range requestEncoders() {
				m, err := encode(r)
				if err != nil || len(m.Front) == 0 {
					t.Fatal("snapshot compound not encoded", shape, snap, version, err)
				}
			}
			got, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			head := sparseReadCompoundRequest(ops)
			want, err := EncodeRequest(head, oracleFeatures, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			// Only the eight snap bytes differ from the head request.
			var noSnap, at [8]byte
			binary.LittleEndian.PutUint64(noSnap[:], cephosd.NoSnap)
			binary.LittleEndian.PutUint64(at[:], snap)
			if len(got.Front) != len(want.Front) || bytes.Count(want.Front, noSnap[:]) != 1 || !bytes.Equal(bytes.Replace(want.Front, noSnap[:], at[:], 1), got.Front) {
				t.Fatal("snapshot compound differs from the head request beyond its snap id", shape, snap)
			}
		}
	}
	alone := sparseReadCompoundRequest(sparseReadCompoundAdmitted()["read-first"][1:])
	alone.ReadSnap = 3
	for version, encode := range requestEncoders() {
		if _, err := encode(alone); err != nil {
			t.Fatal("standalone snapshot SPARSE_READ changed", version, err)
		}
	}
}
