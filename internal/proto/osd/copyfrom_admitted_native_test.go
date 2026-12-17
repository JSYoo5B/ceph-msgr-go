package osd

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// copyFromAdmittedFeatures are the default implemented features of each
// request version of the native vectors; the copy flags need no request bit.
var copyFromAdmittedFeatures = map[uint16]uint64{
	6: 3026423347916342070,
	8: 3386711319181820726,
	9: 3387274269135242038,
}

// copyFromAdmittedShapes are the closed COPY_FROM/COPY_FROM2 inputs of
// testdata/copy-from-admitted-native-provenance.json, one per shape the Go
// client admits on the replicated-PG profiles. legacy marks the shapes that
// also have a v6 vector there because copy-from-native.json has none.
var copyFromAdmittedShapes = []struct {
	name   string
	code   uint16
	input  CopyFromInput
	xattrs bool
	shard  int8
	legacy bool
}{
	{name: "copy-head", code: ceph.OSDOpCopyFrom, shard: -1},
	{name: "copy2-head", code: ceph.OSDOpCopyFrom2, shard: -1},
	{name: "copy2-truncate", code: ceph.OSDOpCopyFrom2, input: CopyFromInput{Flags: CopyFromTruncateSequence, TruncateSequence: 9, TruncateSize: 0xfedcba98}, shard: -1},
	{name: "copy-snapshot", code: ceph.OSDOpCopyFrom, input: CopyFromInput{Snap: 6, Version: 0x0102030405060708, SourceFadvise: OpFadviseSequential}, shard: -1},
	{name: "copy2-snapshot", code: ceph.OSDOpCopyFrom2, input: CopyFromInput{Snap: 6, Version: 0x0102030405060708, SourceFadvise: OpFadviseSequential}, shard: -1},
	{name: "copy-read-flags", code: ceph.OSDOpCopyFrom, input: CopyFromInput{Snap: 6, Version: 0x0102030405060708, Flags: copyFromReadFlags, SourceFadvise: OpFadviseSequential}, shard: -1, legacy: true},
	{name: "copy2-read-flags-truncate", code: ceph.OSDOpCopyFrom2, input: CopyFromInput{Snap: 6, Version: 0x0102030405060708, Flags: copyFromReadFlags | CopyFromTruncateSequence, TruncateSequence: 9, TruncateSize: 0xfedcba98, SourceFadvise: OpFadviseSequential}, shard: -1, legacy: true},
	{name: "copy2-truncate-xattrs", code: ceph.OSDOpCopyFrom2, input: CopyFromInput{Flags: CopyFromTruncateSequence, TruncateSequence: 9, TruncateSize: 0xfedcba98}, xattrs: true, shard: -1, legacy: true},
	{name: "copy-shard", code: ceph.OSDOpCopyFrom, shard: 2},
}

type copyFromAdmittedFixture struct {
	ignoreCacheNativeFixture
	Shape   string `json:"shape"`
	Decoded struct {
		Features   uint64   `json:"features"`
		Flags      uint64   `json:"flags"`
		Seed       uint32   `json:"seed"`
		Shard      int8     `json:"shard"`
		SnapSeq    uint64   `json:"snap_seq"`
		Snaps      []uint64 `json:"snaps"`
		Seconds    uint32   `json:"mtime_seconds"`
		Nanos      uint32   `json:"mtime_nanoseconds"`
		Final      bool     `json:"finish_decode_performed"`
		Operations []struct {
			Code       uint16 `json:"code"`
			Flags      uint32 `json:"flags"`
			PayloadLen uint32 `json:"payload_len"`
			Union      string `json:"union_hex"`
			Input      string `json:"indata_hex"`
		} `json:"operations"`
		Copy struct {
			Object    string `json:"object_hex"`
			Pool      int64  `json:"pool"`
			Key       string `json:"key_hex"`
			Namespace string `json:"namespace_hex"`
			Hash      int64  `json:"hash"`
			Snap      uint64 `json:"snap"`
			Version   uint64 `json:"version"`
			Flags     uint8  `json:"flags"`
			Fadvise   uint32 `json:"fadvise"`
			Sequence  uint32 `json:"truncate_sequence"`
			Size      uint64 `json:"truncate_size"`
		} `json:"copy_from"`
	} `json:"decoded"`
}

type copyFromAdmittedProof struct {
	ignoreCacheNativeProof
	Fixtures map[string]copyFromAdmittedFixture `json:"fixtures"`
}

func copyFromAdmittedRequest(i int) Request {
	shape := copyFromAdmittedShapes[i]
	in := shape.input
	in.Object, in.Locator = "src\x01é", cephosd.Locator{Pool: 8, Key: "source-key", Namespace: "source-ns", Hash: -1}
	r := Request{ClientInc: 1, MapEpoch: 11, Hash: 0x11223344, Object: "copy-codec",
		Locator:      cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1},
		MTimeSeconds: 1700000000, MTimeNanoseconds: 5,
		Operations: []Operation{{Code: shape.code, CopyFrom: in}}}
	if shape.xattrs {
		r.SnapSeq, r.Snaps = 7, []uint64{7, 5, 2}
		r.Operations = append(r.Operations,
			Operation{Code: ceph.OSDOpSetXattr, Xattr: XattrInput{Name: "user.copy"}, Data: []byte("v\x00\xff")},
			Operation{Code: ceph.OSDOpRemoveXattr, Xattr: XattrInput{Name: "user.old"}})
	}
	return r
}

// TestCopyFromAdmittedShapesMatchFreshNativeRequests compares the 21 requests
// of testdata/copy-from-admitted-native-provenance.json (generator
// tools/osd_copy_from_admitted_native_encoder.py, regenerated as described at
// TestIgnoreCacheMatches24FreshNativeRequests) with complete Go segments:
// every admitted COPY_FROM/COPY_FROM2 shape as a v8 and a v9 request (head,
// flagless COPY_FROM2, truncate, snapshot with version and fadvise, the
// source-read copy flags, read flags with truncate, truncate with a
// SETXATTR/RMXATTR suffix under a write SnapContext and an erasure-coded shard
// in spg_t) and, for the three shapes copy-from-native.json lacks, a v6
// request. The v9 shard vector is retained as a codec fact for a request the
// Go v9 codec refuses with ErrRequest: that profile is replicated only. Each is a fresh native ObjectOperation and MOSDOp of Ceph v20.2.4
// through one canonical Message::encode, decoded into a separate object.
//
// The flagless COPY_FROM2 vectors keep the documented difference of
// TestCopyFromFreshNativeRequests: the native Objecter always appends the
// truncate pair (ceph/ceph/blob/v20.2.4/src/osdc/Objecter.h copy_from2) and
// PrimaryLogPG reads it only with TRUNCATE_SEQ
// (ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc do_osd_ops COPY_FROM2), so
// the Go data segment is exactly twelve zero bytes shorter and the front
// differs only in the operation's payload length; the 41-byte header carries
// no segment length and stays identical. These vectors are request codec
// evidence, not copy execution: daemon success is separate.
func TestCopyFromAdmittedShapesMatchFreshNativeRequests(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "copy-from-admitted-native-provenance.json"))
	if err != nil {
		t.Fatal("requires actual fresh pinned native 21-request evidence; no skip or Go-generated substitute", err)
	}
	var proof copyFromAdmittedProof
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	if len(proof.Fixtures) != 21 || proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" || proof.Architecture != "x86_64" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		!proof.Canonical || !proof.Decoder || !proof.Header || proof.SDK.Option != "WITH_JAEGER=OFF" || proof.SDK.HaveJaeger {
		t.Fatal("requires exactly 21 COPY_FROM requests from the pinned amd64 SDK without tracing")
	}
	checkOSDBootstrap(t, proof.Bootstrap)
	for file, want := range map[string]string{"osd_copy_from_admitted_native_encoder.cc": proof.Wrapper, "osd_copy_from_admitted_native_encoder.py": proof.Driver} {
		if prototest.EncoderDigest(t, filepath.Join("..", "..", "..", "tools", file)) != want {
			t.Fatal("native copy source differs from the actual build", file)
		}
	}
	seen := 0
	for _, version := range []uint16{6, 8, 9} {
		for i, shape := range copyFromAdmittedShapes {
			if version == 6 && !shape.legacy {
				continue
			}
			seen++
			name := fmt.Sprintf("copy-from-native-v%d-%s", version, shape.name)
			t.Run(name, func(t *testing.T) {
				f, ok := proof.Fixtures[name]
				if !ok || f.Version != version || f.Shape != shape.name {
					t.Fatal("native COPY_FROM inventory/identity differs")
				}
				header := ignoreCacheNativeBytes(t, f.Header, f.HeaderHash)
				front := ignoreCacheNativeBytes(t, f.Front, f.FrontHash)
				middle := ignoreCacheNativeBytes(t, f.Middle, f.MiddleHash)
				data := ignoreCacheNativeBytes(t, f.Data, f.DataHash)
				msg, err := message.Decode([][]byte{header, front, middle, data})
				if err != nil || msg.Type != ceph.OSDOpMessage || uint16(msg.Version) != version || msg.CompatVersion != 3 || len(middle) != 0 {
					t.Fatal("native COPY_FROM envelope differs", err)
				}
				features := copyFromAdmittedFeatures[version]
				flags := cephosd.FlagOnDisk | FlagReturnVec | FlagWrite
				d := f.Decoded
				if d.Features != features || d.Flags != flags || d.Shard != shape.shard || d.Final != (version >= 8) || d.Seconds != 1700000000 || d.Nanos != 5 {
					t.Fatal("native request features, flags, shard or mtime differ from the model")
				}
				if version == 6 && d.Seed != 0x11223344 || version != 6 && d.Seed != 0x44 {
					t.Fatal("native request PG seed differs")
				}
				r := copyFromAdmittedRequest(i)
				if d.SnapSeq != r.SnapSeq || fmt.Sprint(d.Snaps) != fmt.Sprint(append([]uint64{}, r.Snaps...)) {
					t.Fatal("native write SnapContext differs")
				}
				in := r.Operations[0].CopyFrom
				c := d.Copy
				if c.Object != hex.EncodeToString([]byte(in.Object)) || c.Pool != in.Locator.Pool || c.Key != hex.EncodeToString([]byte(in.Locator.Key)) ||
					c.Namespace != hex.EncodeToString([]byte(in.Locator.Namespace)) || c.Hash != -1 || c.Snap != copyFromSnap(in) || c.Version != in.Version ||
					c.Flags != in.Flags || c.Fadvise != in.SourceFadvise || c.Sequence != in.TruncateSequence || c.Size != in.TruncateSize {
					t.Fatalf("native decoded copy input differs from the model: %+v", c)
				}
				if len(d.Operations) != len(r.Operations) || d.Operations[0].Code != shape.code || d.Operations[0].Flags != 0 {
					t.Fatal("native operation vector differs")
				}
				var got message.Message
				switch version {
				case 6:
					got, err = EncodeRequest(r, features, wire.DefaultLimit)
				case 8:
					got, err = EncodeRequestV8(RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 0x44}, Shard: shape.shard}, features, wire.DefaultLimit)
				case 9:
					got, err = EncodeRequestV9(RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 0x44}, Shard: shape.shard}, features, wire.DefaultLimit)
				}
				if version == 9 && shape.shard >= 0 {
					// Retained codec fact: the v9 profile is replicated only.
					if !errors.Is(err, ErrRequest) || len(got.Front) != 0 {
						t.Fatal("the v9 codec encoded an erasure-coded shard", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
				if shape.code != ceph.OSDOpCopyFrom2 || in.Flags&CopyFromTruncateSequence != 0 {
					if !bytes.Equal(got.Segments()[0], header) || !bytes.Equal(got.Front, front) || !bytes.Equal(got.Middle, middle) || !bytes.Equal(got.Data, data) {
						t.Fatal("Go header/front/middle/data differ from the canonical fresh native request")
					}
					return
				}
				// Flagless COPY_FROM2: the whole difference is the unused
				// native truncate pair. Do not call these bytes identical.
				if len(data) != len(got.Data)+12 || !bytes.Equal(data[:len(got.Data)], got.Data) || !bytes.Equal(data[len(got.Data):], make([]byte, 12)) {
					t.Fatal("flagless native COPY_FROM2 must have exactly twelve extra zero bytes")
				}
				if len(front) != len(got.Front) {
					t.Fatal("native front length differs")
				}
				// The packed operation sits before the trailing snap, snap
				// sequence, snap count, retry attempt and features; its last four
				// bytes are the payload length.
				tail := 8 + 8 + 4 + 8*len(r.Snaps) + 4 + 8
				if version == 6 {
					tail = 59 + 8*len(r.Snaps)
				}
				lengthOffset := len(front) - tail - 4
				if binary.LittleEndian.Uint32(front[lengthOffset:]) != uint32(len(data)) || binary.LittleEndian.Uint32(got.Front[lengthOffset:]) != uint32(len(got.Data)) ||
					!bytes.Equal(front[:lengthOffset], got.Front[:lengthOffset]) || !bytes.Equal(front[lengthOffset+4:], got.Front[lengthOffset+4:]) {
					t.Fatal("difference extends beyond the copy input payload length")
				}
				if !bytes.Equal(got.Segments()[0], header) || len(got.Middle) != 0 {
					t.Fatal("flagless COPY_FROM2 header or middle differs")
				}
			})
		}
	}
	if seen != 21 {
		t.Fatal("closed shape table differs from the native inventory", seen)
	}
}
