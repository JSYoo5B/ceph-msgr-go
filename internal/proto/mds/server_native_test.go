package mds

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

type mdsServerVector struct {
	Type     uint16          `json:"type"`
	Version  uint16          `json:"version"`
	Compat   uint16          `json:"compat"`
	Priority uint16          `json:"priority"`
	TID      uint64          `json:"tid"`
	Features uint64          `json:"features"`
	Header   string          `json:"header_hex"`
	Front    string          `json:"front_hex"`
	Middle   string          `json:"middle_hex"`
	Data     string          `json:"data_hex"`
	Decoded  json.RawMessage `json:"decoded"`
}

// mdsServerVectors loads testdata/mds-server-native-provenance.json: client
// traffic an accepting MDS exchanges that the CLIENT-side vectors do not
// cover, built by fresh native Ceph v20.2.4 (commit
// 7f793731f1b39eb4f465e960113d2363c311b964) objects, encoded by the canonical
// Message::encode with the stated session features (a stock client and MDS
// negotiate CEPH_FEATURES_SUPPORTED_DEFAULT) and decoded again by the native
// decoder: MClientRequest with request head versions 1 and 2,
// MClientReconnect 3, MClientReclaim RESET and FINISH and MClientMetrics as
// a client sends them, and MClientCaps without MDS_INLINE_DATA and
// MClientReclaimReply as an MDS sends them. Regenerate on a Linux amd64
// Docker host with copies of tools/mds_server_native_encoder.{py,cc} and
// tools/native_builder.py, native_env.py, ceph_releases.json and
// native_features.{h,py} in a writable directory mounted at /tools and an empty
// /work:
//
//	docker run --rm -v <tools>:/tools -v <work>:/work --entrypoint python3 \
//	  quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9 \
//	  /tools/mds_server_native_encoder.py --work /work --wrapper /tools/mds_server_native_encoder.cc
//
// The last JSON line of its output is the provenance file. Headers are an
// offline MessageFrame projection (sequence 1, ACK 3), not a ProtocolV2
// capture.
func mdsServerVectors(t *testing.T) map[string]mdsServerVector {
	t.Helper()
	var proof struct {
		Commit       string                     `json:"ceph_commit"`
		Image        string                     `json:"image"`
		Architecture string                     `json:"build_architecture"`
		Wrapper      string                     `json:"wrapper_sha256"`
		Driver       string                     `json:"build_driver_sha256"`
		Bootstrap    map[string]string          `json:"bootstrap_sources_sha256"`
		Canonical    bool                       `json:"canonical_message_encode_verified"`
		Decoder      bool                       `json:"native_payload_decoder_verified"`
		Loader       bool                       `json:"matching_native_loader_verified"`
		Fixtures     map[string]mdsServerVector `json:"fixtures"`
	}
	raw, err := os.ReadFile("testdata/mds-server-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || len(proof.Fixtures) != 8 {
		t.Fatal("pinned native provenance missing")
	}
	producers := map[string]string{"mds_server_native_encoder.cc": proof.Wrapper, "mds_server_native_encoder.py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		if prototest.EncoderDigest(t, filepath.Join("..", "..", "..", "tools", path)) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	return proof.Fixtures
}

// nativeServerMessage frames a vector and checks its envelope against the
// proof's shape: type, versions, priority, TID, sequence 1 and ACK 3.
func nativeServerMessage(t *testing.T, vectors map[string]mdsServerVector, name string) (message.Message, mdsServerVector) {
	t.Helper()
	v, ok := vectors[name]
	if !ok {
		t.Fatal("missing native vector", name)
	}
	header := mdsRoleHex(t, v.Header)
	m, err := message.Decode([][]byte{header, mdsRoleHex(t, v.Front), mdsRoleHex(t, v.Middle), mdsRoleHex(t, v.Data)})
	if err != nil || m.Type != v.Type || m.Version != v.Version || m.CompatVersion != v.Compat || m.Priority != v.Priority ||
		m.Transaction != v.TID || m.Sequence != 1 || m.AckSequence != 3 || !bytes.Equal(header, m.Segments()[0]) {
		t.Fatal("native envelope", name, m, err)
	}
	return m, v
}

func le32(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }

func le64s(vs ...uint64) []byte {
	var out []byte
	for _, v := range vs {
		out = binary.LittleEndian.AppendUint64(out, v)
	}
	return out
}

func utimes(pairs ...uint32) []byte {
	var out []byte
	for _, v := range pairs {
		out = binary.LittleEndian.AppendUint32(out, v)
	}
	return out
}

// TestDecodeClientInboundMatchesFreshNative decodes the stock client's
// messages with DecodeClientInbound at the features they were encoded with,
// compares the fields with the wrapper's inputs and the native decoder's
// receipt, and re-encodes them to the native bytes.
//
//spec:vector MDS daemon peer and client sessions
func TestDecodeClientInboundMatchesFreshNative(t *testing.T) {
	vectors := mdsServerVectors(t)
	release := cephmds.RequestRelease{Ino: 0x10000000000, CapID: 0x7777, Caps: 0x101, Wanted: 1, Seq: 4, IssueSeq: 3, MSeq: 1, DentrySeq: 2, DentryName: "newdir"}
	v1 := cephmds.InboundRequest{HeadVersion: 1, ClientRequest: cephmds.ClientRequest{OldestClientTID: 0x50, MDSMapEpoch: 9, Retry: 3, Forward: 1, Op: cephmds.OpMkdir,
		CallerUID: 1000, CallerGID: 1001, Ino: 0x10000000009, OwnerUID: 1000, OwnerGID: 1001,
		Path: cephmds.FilePath{Ino: 0x10000000000, Path: "newdir"}, Releases: []cephmds.RequestRelease{release},
		Stamp: cephmds.Time{Seconds: 1700000700, Nanoseconds: 11}, GIDs: []uint64{1001, 1002}, AlternateName: []byte("alt-newdir")}}
	copy(v1.Args[:], le32(0o40755))
	v2 := cephmds.InboundRequest{HeadVersion: 2, ClientRequest: cephmds.ClientRequest{OldestClientTID: 0x50, MDSMapEpoch: 10, Retry: 300, Forward: 2, Op: cephmds.OpSetxattr,
		CallerUID: 2000, CallerGID: 2001, OwnerUID: 2000, OwnerGID: 2001,
		Path: cephmds.FilePath{Ino: 0x10000000001}, Path2: cephmds.FilePath{Path: "user.key"}, Stamp: cephmds.Time{Seconds: 1700000701, Nanoseconds: 12}, Data: []byte("xattr-value")}}
	copy(v2.Args[:], append(le32(1), le32(33)...))
	var receipt struct {
		Flock string `json:"flock_hex"`
	}
	if err := json.Unmarshal(vectors["reconnect-v3"].Decoded, &receipt); err != nil {
		t.Fatal(err)
	}
	flock := mdsRoleHex(t, receipt.Flock)
	if len(flock) != 4+41+4 {
		t.Fatal("native flock blob size", len(flock))
	}
	metric := func(typ uint32, version uint8, payload []byte) cephmds.ClientMetric {
		return cephmds.ClientMetric{Type: typ, Version: version, Compat: 1, Payload: payload}
	}
	want := map[string]ClientInbound{
		"request-head-v1": {TID: 0x51, Request: &v1},
		"request-head-v2": {TID: 0x52, Request: &v2},
		"reconnect-v3": {Reconnect: &cephmds.InboundReconnect{Version: 3, Caps: []cephmds.CapReconnect{
			{Ino: 0x10000000000, CapID: 0x7778, Issued: 1, SnapRealm: 1, PathBase: 1, Path: "dir", SnapFollows: NoSnap},
			{Ino: 0x10000000001, CapID: 0x7777, Wanted: 0x800, Issued: 0x101, SnapRealm: 0x10000000000, PathBase: 0x10000000000, Path: "file", SnapFollows: 5, Flock: flock},
		}}},
		"reclaim-reset":  {Reclaim: &cephmds.Reclaim{UUID: "4f5c0a7e-uuid-of-client", Flags: cephmds.ReclaimReset}},
		"reclaim-finish": {Reclaim: &cephmds.Reclaim{Flags: cephmds.ReclaimFinish}},
		"metrics": {Metrics: &cephmds.ClientMetrics{Updates: []cephmds.ClientMetric{
			metric(0, 1, le64s(11, 12, 13)),
			metric(1, 2, append(utimes(1, 2, 3, 4), le64s(5, 6)...)),
			metric(2, 2, append(utimes(7, 8, 9, 10), le64s(11, 12)...)),
			metric(3, 2, append(utimes(13, 14, 15, 16), le64s(17, 18)...)),
			metric(4, 1, le64s(19, 20, 21)),
			metric(5, 1, le64s(22, 23)),
			metric(6, 1, le64s(24, 25)),
			metric(7, 1, le64s(26, 27)),
			metric(8, 1, le64s(28, 29)),
			metric(9, 1, le64s(30, 31)),
		}}},
	}
	receipts := map[string]string{
		"request-head-v1": `{"head_version":1,"retry":3,"forward":1,"owner_uid":1000,"releases":1,"path":"newdir"}`,
		"request-head-v2": `{"head_version":2,"retry":300,"legacy_retry":44,"forward":2,"owner_uid":2000,"path2":"user.key"}`,
		"reclaim-reset":   `{"uuid":"4f5c0a7e-uuid-of-client","flags":1}`,
		"reclaim-finish":  `{"uuid":"","flags":2147483648}`,
		"metrics":         `{"types":[0,1,2,3,4,5,6,7,8,9]}`,
	}
	for name, w := range want {
		m, v := nativeServerMessage(t, vectors, name)
		if r, ok := receipts[name]; ok && !jsonEqual(t, v.Decoded, r) {
			t.Fatal(name, "native receipt", string(v.Decoded))
		}
		got, known, err := DecodeClientInbound(m, v.Features, 0)
		if !known || err != nil {
			t.Fatal(name, known, err)
		}
		if !reflect.DeepEqual(got, w) {
			t.Fatalf("%s: decoded\n%+v\nwant\n%+v", name, got, w)
		}
		again := encodeInbound(t, got)
		if w.Metrics != nil {
			again, err = EncodeClientMetrics(*w.Metrics, []byte{255, 255})
			if err != nil || again.Type != m.Type || again.Priority != m.Priority {
				t.Fatal("native metric envelope", err, again.Priority, m.Priority)
			}
		}
		if again.Version != m.Version || again.CompatVersion != m.CompatVersion ||
			!bytes.Equal(again.Front, m.Front) || !bytes.Equal(again.Middle, m.Middle) || !bytes.Equal(again.Data, m.Data) {
			t.Fatal(name, "decoded native message does not re-encode to the native bytes")
		}
	}
	// The native receipts confirm the native decoder's own view.
	var reconnect struct{ Caps, Realms int }
	if json.Unmarshal(vectors["reconnect-v3"].Decoded, &reconnect) != nil || reconnect.Caps != 2 || reconnect.Realms != 0 {
		t.Fatal("native reconnect v3 receipt", string(vectors["reconnect-v3"].Decoded))
	}
	// The stock client's v3 reconnect needs MDSENC; without it the session
	// selects a form that is not implemented.
	m, v := nativeServerMessage(t, vectors, "reconnect-v3")
	if _, _, err := DecodeClientInbound(m, v.Features&^featureMDSEnc, 0); !errors.Is(err, cephmds.ErrServerMessageVersion) {
		t.Fatal(err)
	}
}

func jsonEqual(t *testing.T, raw json.RawMessage, want string) bool {
	t.Helper()
	var a, b any
	if json.Unmarshal(raw, &a) != nil || json.Unmarshal([]byte(want), &b) != nil {
		t.Fatal("receipt JSON")
	}
	return reflect.DeepEqual(a, b)
}

// TestEncodeClientOutboundMatchesFreshNative builds the stock MDS's messages
// from the wrapper's inputs and requires the native envelope and bytes.
//
//spec:vector MDS daemon peer and client sessions
func TestEncodeClientOutboundMatchesFreshNative(t *testing.T) {
	vectors := mdsServerVectors(t)
	grant := cephmds.Caps{Op: cephmds.CapOpGrant, Ino: 0x10000000001, Realm: 0x10000000000, CapID: 0x7777, Seq: 11, IssueSeq: 2, MigrateSeq: 1,
		Caps: 0x901, Wanted: 0x800, UID: 1000, GID: 1001, Mode: 0o100644, NLink: 1, Size: 4096, MaxSize: 4194304,
		MTime: cephmds.Time{Seconds: 1700000800, Nanoseconds: 1}, ATime: cephmds.Time{Seconds: 1700000800, Nanoseconds: 2}, CTime: cephmds.Time{Seconds: 1700000800, Nanoseconds: 3},
		Layout:        cephmds.FileLayout{StripeUnit: 4194304, StripeCount: 1, ObjectSize: 4194304, Pool: 2},
		InlineVersion: 6, OSDEpochBarrier: 19, BTime: cephmds.Time{Seconds: 1700000000, Nanoseconds: 5}, ChangeAttr: 3, Files: -1, Subdirs: -1}
	reply := cephmds.ReclaimReply{Epoch: 42, Addresses: []ceph.Address{
		{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:6800")},
		{Type: 1, Nonce: 78, Endpoint: netip.MustParseAddrPort("[2001:db8::9]:6801")}}}
	outbound := map[string]cephmds.ClientOutbound{"caps-grant-no-inline": {Caps: &grant}, "reclaim-reply": {ReclaimReply: &reply}}
	receipts := map[string]string{
		"caps-grant-no-inline": `{"inline_version":6,"inline_data_bytes":0}`,
		"reclaim-reply":        `{"epoch":42,"addresses":2}`,
	}
	for name, o := range outbound {
		native, v := nativeServerMessage(t, vectors, name)
		if !jsonEqual(t, v.Decoded, receipts[name]) {
			t.Fatal(name, "native receipt", string(v.Decoded))
		}
		got, err := EncodeClientOutbound(o, v.Features, 0)
		if err != nil {
			t.Fatal(name, err)
		}
		if got.Type != native.Type || got.Version != native.Version || got.CompatVersion != native.CompatVersion ||
			got.Priority != native.Priority || got.Transaction != native.Transaction ||
			!bytes.Equal(got.Front, native.Front) || !bytes.Equal(got.Middle, native.Middle) || len(got.Data) != 0 {
			t.Fatal(name, "Go encoding differs from the native message")
		}
	}
	// The native encoder dropped inline data on this session; the Go encoder
	// refuses to drop it.
	native, v := nativeServerMessage(t, vectors, "caps-grant-no-inline")
	if v.Features&featureMDSInlineData != 0 || v.Features&(featureFlock|featureExportPeer) != featureFlock|featureExportPeer {
		t.Fatal("native caps vector features", v.Features)
	}
	withInline := grant
	withInline.InlineData = []byte("dropped")
	if _, err := EncodeServerCaps(withInline, 0, v.Features, 0); !errors.Is(err, cephmds.ErrServerMessageContent) {
		t.Fatal(err)
	}
	// The same bytes decode as a client's caps message on that session.
	if in, _, err := DecodeClientInbound(native, v.Features, 0); err != nil || !reflect.DeepEqual(*in.Caps, grant) {
		t.Fatal(err)
	}
}
