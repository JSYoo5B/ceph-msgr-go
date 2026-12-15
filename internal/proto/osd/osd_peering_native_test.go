package osd

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"
)

// The OSD role's peering and replication messages (daemon/osd part 2)
// compared with native vectors. Regenerate
// testdata/osd-role-peering-native-provenance.json on a Linux
// amd64 Docker host with the tools directory mounted writable at /tools and
// a cache or empty directory at /work:
//
//	docker run --rm -v <tools>:/tools -v <work>:/work \
//	  quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9 \
//	  python3 /tools/osd_role_peering_native_encoder.py --work /work --wrapper /tools/osd_role_peering_native_encoder.cc
//
// The last JSON line of its output is the provenance file. Every vector
// comes from a fresh native message through Message::encode, decoded again
// natively before it was written, encoded for CEPH_FEATURES_ALL or, for the
// older nested EC forms, for that mask without their selecting bit. The
// nested structures the library carries raw were encoded natively beside the
// vectors. The "-trace" vectors are native encodings whose zero trace was
// replaced by nonzero IDs and decoded natively again, because the pinned
// encoder writes no other trace. Refusals of versions inside a compat range
// are the native vectors with only their header version changed: no pinned
// encoder writes those versions (MOSDRepOp::encode_payload and the other
// encoders set their head version), and the pinned MOSDRepOp decoder asserts
// rather than refuses versions 1 and 2, so no native producer exists for
// them.

type peeringVector struct {
	Type     uint16 `json:"type"`
	Version  uint16 `json:"version"`
	Compat   uint16 `json:"compat"`
	TID      uint64 `json:"tid"`
	Priority uint16 `json:"priority"`
	Header   string `json:"header_hex"`
	Front    string `json:"front_hex"`
	Middle   string `json:"middle_hex"`
	Data     string `json:"data_hex"`
}

type peeringProof struct {
	vectors    map[string]peeringVector
	structures map[string][]byte
}

func peeringHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func loadPeeringProof(t *testing.T) peeringProof {
	t.Helper()
	var proof struct {
		Commit       string                   `json:"ceph_commit"`
		Image        string                   `json:"image"`
		Architecture string                   `json:"build_architecture"`
		Wrapper      string                   `json:"wrapper_sha256"`
		Driver       string                   `json:"build_driver_sha256"`
		Bootstrap    map[string]string        `json:"bootstrap_sources_sha256"`
		Canonical    bool                     `json:"canonical_message_encode_verified"`
		Decoder      bool                     `json:"native_payload_decoder_verified"`
		Loader       bool                     `json:"matching_native_loader_verified"`
		Features     string                   `json:"encode_features"`
		Fixtures     map[string]peeringVector `json:"fixtures"`
		Structures   map[string]string        `json:"structures"`
	}
	raw, err := os.ReadFile(filepath.Join("testdata", "osd-role-peering-native-provenance.json"))
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || proof.Features != "CEPH_FEATURES_ALL" {
		t.Fatal("pinned native provenance missing")
	}
	producers := map[string]string{"osd_role_peering_native_encoder.cc": proof.Wrapper, "osd_role_peering_native_encoder.py": proof.Driver}
	for _, path := range []string{"mon_ping_native_encoder.py", "mon_ping_native_encoder.cc"} {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		b, err := os.ReadFile(filepath.Join("..", "..", "..", "tools", path))
		if err != nil {
			t.Fatal(err)
		}
		if sum := sha256.Sum256(b); hex.EncodeToString(sum[:]) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	out := peeringProof{vectors: proof.Fixtures, structures: map[string][]byte{}}
	for name, s := range proof.Structures {
		out.structures[name] = peeringHex(t, s)
	}
	return out
}

func (p peeringProof) structure(t *testing.T, name string) []byte {
	t.Helper()
	b, ok := p.structures[name]
	if !ok || len(b) == 0 {
		t.Fatal("missing native structure", name)
	}
	return b
}

func (p peeringProof) message(t *testing.T, name string) message.Message {
	t.Helper()
	v, ok := p.vectors[name]
	if !ok {
		t.Fatal("missing native vector", name)
	}
	m, err := message.Decode([][]byte{peeringHex(t, v.Header)})
	if err != nil || m.Type != v.Type || m.Version != v.Version || m.CompatVersion != v.Compat || m.Priority != v.Priority || m.Transaction != v.TID {
		t.Fatal("native envelope", name, m, err)
	}
	m.Front, m.Middle, m.Data = peeringHex(t, v.Front), peeringHex(t, v.Middle), peeringHex(t, v.Data)
	return m
}

// nestedRest is the remainder of a native nested EC structure after its
// 6-byte envelope and the identity the library decodes (prefix bytes), with
// the envelope checked against the pinned version and compat.
func nestedRest(t *testing.T, b []byte, version, compat uint8, prefix int) []byte {
	t.Helper()
	if len(b) < 6+prefix || b[0] != version || b[1] != compat {
		t.Fatalf("native nested structure %d/%d, want %d/%d", b[0], b[1], version, compat)
	}
	return b[6+prefix:]
}

type peeringCase struct {
	want   func(m message.Message) any
	decode func(message.Message, uint32) (any, error)
	encode func(any) (message.Message, error)
}

// peeringNativeCases are the producer's values for every native vector.
// Values the native producer chose as raw nested structures are its
// structure files; segments are the native message's own.
func peeringNativeCases(t *testing.T, p peeringProof) map[string]peeringCase {
	pgEC, pgRep := ceph.PGID{Pool: 6, Seed: 3}, ceph.PGID{Pool: 5, Seed: 0x15}
	rep := cephosd.SPGID{PG: pgRep, Shard: -1}
	reqID := cephosd.OSDReqID{NameType: 8, NameNum: 4123, TID: 0x1122, Inc: 7} // entity_name_t::CLIENT(4123)
	repObject := cephosd.HObject{Name: "go-obj", Snap: 0xfffffffffffffffe, Hash: 0x8c3d2115, Namespace: "ns", Pool: 5}
	lease := cephosd.PGLease{ReadableUntil: SpanOf(1500 * time.Millisecond), ReadableUntilUB: SpanOf(3250 * time.Millisecond), Interval: SpanOf(16 * time.Second)}
	ack := cephosd.PGLeaseAck{ReadableUntilUB: SpanOf(3250 * time.Millisecond)}
	trace := cephosd.BlkinTrace{TraceID: 0x0102030405060708, SpanID: 0x1112131415161718, ParentSpanID: 0x2122232425262728}
	traced := func(name string) bool { return len(name) > 6 && name[len(name)-6:] == "-trace" }
	cases := map[string]peeringCase{}
	limit := uint32(1 << 20)

	cases["notify2"] = peeringCase{
		want: func(message.Message) any {
			return cephosd.OSDPGNotify2{PG: cephosd.SPGID{PG: pgEC, Shard: 1}, Notify: cephosd.PGNotify{QueryEpoch: 40, EpochSent: 41, Info: p.structure(t, "info-ec"), To: 1, From: 2,
				PastIntervals: p.structure(t, "past-intervals"), PGFeatures: 1}}
		},
		decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGNotify2(m, l) },
		encode: func(v any) (message.Message, error) { return EncodeOSDPGNotify2(v.(cephosd.OSDPGNotify2), limit) },
	}
	for name, q := range map[string]cephosd.PGQuery{
		"query2-info": {Type: cephosd.PGQueryInfo, EpochSent: 42},
		"query2-log":  {Type: cephosd.PGQueryLog, Since: ceph.EVersion{Version: 7, Epoch: 40}, EpochSent: 43},
	} {
		cases[name] = peeringCase{
			want: func(message.Message) any {
				q.History, q.To, q.From = p.structure(t, "history"), 2, 1
				return cephosd.OSDPGQuery2{PG: cephosd.SPGID{PG: pgEC, Shard: 2}, Query: q}
			},
			decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGQuery2(m, l) },
			encode: func(v any) (message.Message, error) { return EncodeOSDPGQuery2(v.(cephosd.OSDPGQuery2), limit) },
		}
	}
	for name, leases := range map[string][2]bool{"info2": {}, "info2-lease": {true, false}, "info2-lease-ack": {false, true}, "info2-both": {true, true}} {
		cases[name] = peeringCase{
			want: func(message.Message) any {
				i := cephosd.OSDPGInfo2{PG: rep, EpochSent: 45, MinEpoch: 44, Info: p.structure(t, "info-rep")}
				if leases[0] {
					i.Lease = &lease
				}
				if leases[1] {
					i.LeaseAck = &ack
				}
				return i
			},
			decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGInfo2(m, l) },
			encode: func(v any) (message.Message, error) { return EncodeOSDPGInfo2(v.(cephosd.OSDPGInfo2), limit) },
		}
	}
	for _, name := range []string{"log", "log-lease"} {
		cases[name] = peeringCase{
			want: func(message.Message) any {
				l := cephosd.OSDPGLog{Epoch: 46, QueryEpoch: 45, Info: p.structure(t, "info-rep"), Log: p.structure(t, "log.log"), Missing: p.structure(t, "log.missing"),
					PastIntervals: p.structure(t, "past-intervals"), To: 1, From: 0}
				if name == "log-lease" {
					l.Lease = &lease
				}
				return l
			},
			decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGLog(m, l) },
			encode: func(v any) (message.Message, error) { return EncodeOSDPGLog(v.(cephosd.OSDPGLog), limit) },
		}
	}
	cases["trim"] = peeringCase{
		want: func(message.Message) any {
			return cephosd.OSDPGTrim{Epoch: 47, PG: cephosd.SPGID{PG: pgEC, Shard: 1}, TrimTo: ceph.EVersion{Version: 20, Epoch: 46}}
		},
		decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGTrim(m, l) },
		encode: func(v any) (message.Message, error) { return EncodeOSDPGTrim(v.(cephosd.OSDPGTrim), limit) },
	}
	cases["lease"] = peeringCase{
		want: func(message.Message) any {
			return cephosd.OSDPGLease{Epoch: 48, PG: rep, Lease: cephosd.PGLease{ReadableUntil: SpanOf(-250 * time.Millisecond), ReadableUntilUB: SpanOf(3250 * time.Millisecond), Interval: SpanOf(16 * time.Second)}}
		},
		decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGLease(m, l) },
		encode: func(v any) (message.Message, error) { return EncodeOSDPGLease(v.(cephosd.OSDPGLease), limit) },
	}
	cases["lease-ack"] = peeringCase{
		want:   func(message.Message) any { return cephosd.OSDPGLeaseAck{Epoch: 48, PG: rep, LeaseAck: ack} },
		decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGLeaseAck(m, l) },
		encode: func(v any) (message.Message, error) { return EncodeOSDPGLeaseAck(v.(cephosd.OSDPGLeaseAck), limit) },
	}
	cases["remove"] = peeringCase{
		want: func(message.Message) any {
			return cephosd.OSDPGRemove{Epoch: 49, PGs: []cephosd.SPGID{rep, {PG: pgEC, Shard: 2}}}
		},
		decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGRemove(m, l) },
		encode: func(v any) (message.Message, error) { return EncodeOSDPGRemove(v.(cephosd.OSDPGRemove), limit) },
	}
	for _, name := range []string{"repop-middle", "repop-data", "repop-trace"} {
		cases[name] = peeringCase{
			want: func(m message.Message) any {
				op := cephosd.OSDRepOp{TID: 0x7788, MapEpoch: 50, MinEpoch: 48, ReqID: reqID, PG: rep, Object: repObject, AcksWanted: cephosd.OSDFlagAck | cephosd.OSDFlagOnDisk,
					Version: ceph.EVersion{Version: 13, Epoch: 50}, LogEntries: p.structure(t, "repop.logbl"), PGStats: p.structure(t, "repop.pg-stats"),
					PGTrimTo: ceph.EVersion{Version: 2, Epoch: 40}, NewTempObject: p.structure(t, "repop.no-temp"), DiscardTempObject: p.structure(t, "repop.no-temp"),
					From: ceph.PGShard{OSD: 1, Shard: -1}, PGCommittedTo: ceph.EVersion{Version: 12, Epoch: 50}, Middle: m.Middle, Data: m.Data}
				if name == "repop-middle" {
					op.NewTempObject, op.HitSetHistory = p.structure(t, "repop.new-temp"), p.structure(t, "repop.hit-set")
				}
				if traced(name) {
					op.Trace = trace
				}
				return op
			},
			decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDRepOp(m, l) },
			encode: func(v any) (message.Message, error) { return EncodeOSDRepOp(v.(cephosd.OSDRepOp), limit) },
		}
	}
	for _, name := range []string{"repop-reply", "repop-reply-trace"} {
		cases[name] = peeringCase{
			want: func(message.Message) any {
				// The native constructor's correlation, rebuilt by Reply
				// from the request the producer answered.
				request := cephosd.OSDRepOp{TID: 0x99aa, MapEpoch: 51, MinEpoch: 49, ReqID: reqID, PG: cephosd.SPGID{PG: pgEC, Shard: 2}, From: ceph.PGShard{OSD: 1, Shard: 0}}
				r := request.Reply(ceph.PGShard{OSD: 4, Shard: 2}, 0, 52, cephosd.OSDFlagOnDisk, ceph.EVersion{Version: 1, Epoch: 51})
				if traced(name) {
					r.Trace = trace
				}
				return r
			},
			decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDRepOpReply(m, l) },
			encode: func(v any) (message.Message, error) { return EncodeOSDRepOpReply(v.(cephosd.OSDRepOpReply), limit) },
		}
	}
	cases["pct"] = peeringCase{
		want: func(message.Message) any {
			return cephosd.OSDPGPCT{MapEpoch: 53, MinEpoch: 51, PG: rep, PGCommittedTo: ceph.EVersion{Version: 20, Epoch: 53}}
		},
		decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGPCT(m, l) },
		encode: func(v any) (message.Message, error) { return EncodeOSDPGPCT(v.(cephosd.OSDPGPCT), limit) },
	}
	update := func() cephosd.OSDPGUpdateLogMissing {
		return cephosd.OSDPGUpdateLogMissing{MapEpoch: 54, PG: cephosd.SPGID{PG: pgEC, Shard: 1}, From: 0, RepTID: 0x55aa,
			Entries:  [][]byte{p.structure(t, "update-log-missing.entry0"), p.structure(t, "update-log-missing.entry1")},
			MinEpoch: 52, PGTrimTo: ceph.EVersion{Version: 2, Epoch: 40}, PGCommittedTo: ceph.EVersion{Version: 30, Epoch: 54}}
	}
	cases["update-log-missing"] = peeringCase{
		want:   func(message.Message) any { return update() },
		decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGUpdateLogMissing(m, l) },
		encode: func(v any) (message.Message, error) {
			return EncodeOSDPGUpdateLogMissing(v.(cephosd.OSDPGUpdateLogMissing), limit)
		},
	}
	cases["update-log-missing-reply"] = peeringCase{
		want:   func(message.Message) any { return update().Reply(1, ceph.EVersion{Version: 31, Epoch: 54}) },
		decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDPGUpdateLogMissingReply(m, l) },
		encode: func(v any) (message.Message, error) {
			return EncodeOSDPGUpdateLogMissingReply(v.(cephosd.OSDPGUpdateLogMissingReply), limit)
		},
	}
	// ECSubWrite identity: pg_shard_t (11 bytes), tid (8), osd_reqid_t (27).
	for name, form := range map[string]struct {
		op              string
		version, compat uint8
	}{"ec-write": {"ec-write.op", 5, 1}, "ec-write-v4": {"ec-write-v4.op", 4, 1}, "ec-write-trace": {"ec-write.op", 5, 1}} {
		cases[name] = peeringCase{
			want: func(m message.Message) any {
				w := cephosd.OSDECSubOpWrite{PG: cephosd.SPGID{PG: pgEC, Shard: 2}, MapEpoch: 55, MinEpoch: 53, Data: m.Data,
					Op: cephosd.ECSubWrite{Version: form.version, From: ceph.PGShard{OSD: 1, Shard: 0}, TID: 0x6611, ReqID: reqID,
						Rest: nestedRest(t, p.structure(t, form.op), form.version, form.compat, 11+8+27)}}
				if traced(name) {
					w.Trace = trace
				}
				return w
			},
			decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDECSubOpWrite(m, l) },
			encode: func(v any) (message.Message, error) { return EncodeOSDECSubOpWrite(v.(cephosd.OSDECSubOpWrite), limit) },
		}
	}
	for _, name := range []string{"ec-write-reply", "ec-write-reply-trace"} {
		cases[name] = peeringCase{
			want: func(message.Message) any {
				r := cephosd.OSDECSubOpWriteReply{PG: cephosd.SPGID{PG: pgEC, Shard: 0}, MapEpoch: 55, MinEpoch: 53,
					Op: cephosd.ECSubWriteReply{From: ceph.PGShard{OSD: 3, Shard: 2}, TID: 0x6611, LastComplete: ceph.EVersion{Version: 40, Epoch: 55}, Committed: true, Applied: true}}
				if traced(name) {
					r.Trace = trace
				}
				return r
			},
			decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDECSubOpWriteReply(m, l) },
			encode: func(v any) (message.Message, error) {
				return EncodeOSDECSubOpWriteReply(v.(cephosd.OSDECSubOpWriteReply), limit)
			},
		}
	}
	// ECSubRead and ECSubReadReply identity: pg_shard_t (11 bytes), tid (8).
	for name, form := range map[string]struct {
		op              string
		version, compat uint8
	}{"ec-read": {"ec-read.op", 3, 2}, "ec-read-trace": {"ec-read.op", 3, 2}} {
		cases[name] = peeringCase{
			want: func(message.Message) any {
				r := cephosd.OSDECSubOpRead{PG: cephosd.SPGID{PG: pgEC, Shard: 2}, MapEpoch: 56, MinEpoch: 53, Cost: 4096,
					Op: cephosd.ECSubRead{Version: form.version, From: ceph.PGShard{OSD: 1, Shard: 0}, TID: 0x6622, Rest: nestedRest(t, p.structure(t, form.op), form.version, form.compat, 11+8)}}
				if traced(name) {
					r.Trace = trace
				}
				return r
			},
			decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDECSubOpRead(m, l) },
			encode: func(v any) (message.Message, error) { return EncodeOSDECSubOpRead(v.(cephosd.OSDECSubOpRead), limit) },
		}
	}
	for name, form := range map[string]struct {
		op              string
		version, compat uint8
	}{"ec-read-reply": {"ec-read-reply.op", 2, 2}, "ec-read-reply-v1": {"ec-read-reply-v1.op", 1, 1}, "ec-read-reply-trace": {"ec-read-reply.op", 2, 2}} {
		cases[name] = peeringCase{
			want: func(m message.Message) any {
				r := cephosd.OSDECSubOpReadReply{PG: cephosd.SPGID{PG: pgEC, Shard: 0}, MapEpoch: 56, MinEpoch: 53, Data: m.Data,
					Op: cephosd.ECSubReadReply{Version: form.version, From: ceph.PGShard{OSD: 3, Shard: 2}, TID: 0x6622, Rest: nestedRest(t, p.structure(t, form.op), form.version, form.compat, 11+8)}}
				if traced(name) {
					r.Trace = trace
				}
				return r
			},
			decode: func(m message.Message, l uint32) (any, error) { return DecodeOSDECSubOpReadReply(m, l) },
			encode: func(v any) (message.Message, error) {
				return EncodeOSDECSubOpReadReply(v.(cephosd.OSDECSubOpReadReply), limit)
			},
		}
	}
	return cases
}

// TestOSDPeeringMatchesNative decodes every native vector to the producer's
// values and encodes those values back to the native bytes: header type,
// version, compat, priority and TID, front, middle and data.
//
//spec:vector OSD daemon peering and replication messages
func TestOSDPeeringMatchesNative(t *testing.T) {
	p := loadPeeringProof(t)
	cases := peeringNativeCases(t, p)
	names := make([]string, 0, len(p.vectors))
	for name := range p.vectors {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) != len(cases) || len(cases) != 31 {
		t.Fatalf("native vectors %v; cases %d", names, len(cases))
	}
	for _, name := range names {
		c, ok := cases[name]
		if !ok {
			t.Fatal("native vector without a case", name)
		}
		native := p.message(t, name)
		want := c.want(native)
		got, err := c.decode(native, 1<<20)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: decoded %+v %v; want %+v", name, got, err, want)
		}
		encoded, err := c.encode(want)
		if err != nil || encoded.Type != native.Type || encoded.Version != native.Version || encoded.CompatVersion != native.CompatVersion ||
			encoded.Priority != native.Priority || encoded.Transaction != native.Transaction || !bytes.Equal(encoded.Front, native.Front) ||
			!bytes.Equal(encoded.Middle, native.Middle) || !bytes.Equal(encoded.Data, native.Data) {
			t.Fatalf("%s: Go %d %d/%d prio %d tid %#x %x; native %d %d/%d prio %d tid %#x %x (%v)", name, encoded.Type, encoded.Version, encoded.CompatVersion,
				encoded.Priority, encoded.Transaction, encoded.Front, native.Type, native.Version, native.CompatVersion, native.Priority, native.Transaction, native.Front, err)
		}
	}
	// The aligned MOSDRepOp carries its transaction in both segments, the
	// pre-Tentacle one in data alone.
	if m := p.message(t, "repop-middle"); len(m.Middle) == 0 || len(m.Data) == 0 {
		t.Fatal("aligned native MOSDRepOp segments")
	}
	if m := p.message(t, "repop-data"); len(m.Middle) != 0 || len(m.Data) == 0 {
		t.Fatal("pre-Tentacle native MOSDRepOp segments")
	}
}

// TestOSDPeeringNativeRefusals refuses the native vectors with a header
// version inside the compat range that no pinned encoder writes (MOSDRepOp 1
// and 2 among them), truncated, with trailing bytes and over the limit.
//
//spec:vector OSD daemon peering and replication messages
func TestOSDPeeringNativeRefusals(t *testing.T) {
	p := loadPeeringProof(t)
	cases := peeringNativeCases(t, p)
	for name, versions := range map[string][]uint16{
		"repop-middle": {1, 2}, "repop-data": {1, 2}, "repop-reply": {1}, "update-log-missing": {1, 2}, "update-log-missing-reply": {1, 2},
		"ec-write": {1}, "ec-write-reply": {1}, "ec-read": {1, 2, 3}, "ec-read-reply": {1},
	} {
		native := p.message(t, name)
		for _, v := range versions {
			if _, err := cases[name].decode(prototest.WithHeader(native, v, native.CompatVersion), 1<<20); !errors.Is(err, cephosd.ErrOSDPeerVersion) {
				t.Errorf("%s version %d: %v", name, v, err)
			}
		}
	}
	for name, c := range cases {
		native := p.message(t, name)
		total := uint32(len(native.Front) + len(native.Middle) + len(native.Data))
		for mutation, m := range map[string]message.Message{
			"truncated": prototest.WithFront(native, native.Front[:len(native.Front)-1]),
			"trailing":  prototest.WithFront(native, append(bytes.Clone(native.Front), 0)),
			"compat":    prototest.WithHeader(native, native.Version, native.Version+1),
		} {
			if _, err := c.decode(m, 1<<20); err == nil {
				t.Errorf("%s %s admitted", name, mutation)
			}
		}
		if _, err := c.decode(native, total-1); err == nil {
			t.Errorf("%s over the limit admitted", name)
		}
	}
}
