package mds

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type mdsPeerVector struct {
	Type     uint16          `json:"type"`
	Version  uint16          `json:"version"`
	Compat   uint16          `json:"compat"`
	Priority uint16          `json:"priority"`
	TID      uint64          `json:"tid"`
	Header   string          `json:"header_hex"`
	Front    string          `json:"front_hex"`
	Middle   string          `json:"middle_hex"`
	Data     string          `json:"data_hex"`
	Decoded  json.RawMessage `json:"decoded"`
}

// mdsPeerVectors loads testdata/mds-peer-native-provenance.json: every
// message of the MDS daemon role's MDCache and Migrator ports, and the
// MMDSMap a rank sends a peer, built by fresh native Ceph v20.2.4 (commit
// 7f793731f1b39eb4f465e960113d2363c311b964) objects, encoded by the
// canonical Message::encode with the MDS-peer session's features and
// decoded again by a fresh native decoder, whose fields are the vector's
// decoded JSON (Go field names; bufferlists and raw collections as base64).
// Regenerate on a Linux amd64 Docker host with copies of
// tools/mds_peer_native_encoder.{py,cc} and
// tools/native_builder.py, native_env.py, ceph_releases.json and
// native_features.{h,py} in a writable directory mounted at /tools and an empty
// /work:
//
//	docker run --rm -v <tools>:/tools -v <work>:/work --entrypoint python3 \
//	  quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9 \
//	  /tools/mds_peer_native_encoder.py --work /work --wrapper /tools/mds_peer_native_encoder.cc
//
// The last JSON line of its output is the provenance file. Headers are an
// offline MessageFrame projection (sequence 1, ACK 3), not a ProtocolV2
// capture.
func mdsPeerVectors(t *testing.T) map[string]mdsPeerVector {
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
		Fixtures     map[string]mdsPeerVector `json:"fixtures"`
	}
	raw, err := os.ReadFile("testdata/mds-peer-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || len(proof.Fixtures) != 31 {
		t.Fatal("pinned native provenance missing")
	}
	producers := map[string]string{"mds_peer_native_encoder.cc": proof.Wrapper, "mds_peer_native_encoder.py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		if prototest.MultiReleaseEncoderDigest(t, filepath.Join("..", "..", "..", "tools", path)) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	return proof.Fixtures
}

// nativePeerMessage checks a vector's envelope: the header's type, version,
// compat, priority and TID, and empty middle and data segments.
func nativePeerMessage(t *testing.T, name string, v mdsPeerVector) (message.Message, []byte) {
	t.Helper()
	header := mdsRoleHex(t, v.Header)
	m, err := message.Decode([][]byte{header, mdsRoleHex(t, v.Front), nil, nil})
	if err != nil || m.Type != v.Type || m.Version != v.Version || m.CompatVersion != v.Compat || m.Priority != v.Priority ||
		m.Transaction != v.TID || m.Sequence != 1 || m.AckSequence != 3 || v.Middle != "" || v.Data != "" ||
		!bytes.Equal(header, m.Segments()[0]) {
		t.Fatal("native envelope", name, m, err)
	}
	return m, header
}

// sameNativeFrame requires a Go encoding to frame exactly as the native
// vector: the header segment (type, versions, priority, TID) and the front.
func sameNativeFrame(t *testing.T, name string, got message.Message, nativeHeader, nativeFront []byte) {
	t.Helper()
	got.Sequence, got.AckSequence = 1, 3
	if !bytes.Equal(got.Segments()[0], nativeHeader) || !bytes.Equal(got.Front, nativeFront) ||
		len(got.Middle) != 0 || len(got.Data) != 0 {
		t.Fatalf("%s differs from the native encoding:\n go     %x %x\n native %x %x", name, got.Segments()[0], got.Front, nativeHeader, nativeFront)
	}
}

// normalJSON parses JSON with exact numbers for comparison.
func normalJSON(t *testing.T, raw []byte) any {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// TestMDSPeerMessagesMatchNativeEncoder decodes every native cache and
// migrator vector, compares every decoded field with the native decoder's
// JSON (which must name exactly the Go struct's fields), and re-encodes the
// decoded value to the native header and front byte for byte.
//
//spec:vector MDS daemon peer and client sessions
func TestMDSPeerMessagesMatchNativeEncoder(t *testing.T) {
	vectors := mdsPeerVectors(t)
	types := map[uint16]bool{}
	for name, v := range vectors {
		if name == "mdsmap-peer" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			native, header := nativePeerMessage(t, name, v)
			p, known, err := DecodePeerMessage(native, wire.DefaultLimit)
			if err != nil || !known {
				t.Fatal("native vector refused", known, err)
			}
			value := peerValue(t, p)
			want := reflect.New(value.Type())
			d := json.NewDecoder(bytes.NewReader(v.Decoded))
			d.DisallowUnknownFields()
			if err := d.Decode(want.Interface()); err != nil {
				t.Fatal("native decoded fields", err)
			}
			if !reflect.DeepEqual(want.Elem().Interface(), value.Interface()) {
				t.Fatalf("decoded fields differ from the native decoder:\n go     %+v\n native %+v", value.Interface(), want.Elem().Interface())
			}
			// The native JSON names every field: re-marshalling the Go value
			// reproduces it exactly, so no field went unchecked.
			goJSON, err := json.Marshal(value.Interface())
			if err != nil || !reflect.DeepEqual(normalJSON(t, goJSON), normalJSON(t, v.Decoded)) {
				t.Fatalf("native JSON does not name exactly the Go fields:\n go     %s\n native %s", goJSON, v.Decoded)
			}
			got, err := EncodePeerMessage(p, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			sameNativeFrame(t, name, got, header, native.Front)
			types[v.Type] = true
		})
	}
	checkRankVectors(t, types)
	if len(types) != len(peerHeaders) {
		t.Fatalf("native vectors cover %d of %d message types", len(types), len(peerHeaders))
	}
}

// TestMDSPeerMapMatchesNativeEncoder decodes the MMDSMap a stock rank sends a
// peer (MDSRank::send_message_mds) and re-encodes it from its map bytes.
//
//spec:vector MDS daemon peer and client sessions
func TestMDSPeerMapMatchesNativeEncoder(t *testing.T) {
	v := mdsPeerVectors(t)["mdsmap-peer"]
	native, header := nativePeerMessage(t, "mdsmap-peer", v)
	var receipt struct {
		Epoch     uint32 `json:"epoch"`
		MapFSName string `json:"map_fs_name"`
		Map       string `json:"encoded_map_hex"`
	}
	if err := json.Unmarshal(v.Decoded, &receipt); err != nil {
		t.Fatal(err)
	}
	fsid := [16]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	m, err := DecodeMDSMapMessage(native, wire.DefaultLimit)
	if err != nil || m.FSID != fsid || m.Epoch != receipt.Epoch || m.Epoch != 23 || m.MapFSName != receipt.MapFSName ||
		!bytes.Equal(m.RawMap, mdsRoleHex(t, receipt.Map)) {
		t.Fatalf("native peer MMDSMap decodes to epoch %d: %v", m.Epoch, err)
	}
	if len(m.Map.Daemons) != 1 || m.Map.Daemons[0].Rank != 1 || m.Map.Daemons[0].State != cephmds.StateActive ||
		!reflect.DeepEqual(m.Map.Up, []cephmds.RankGID{{Rank: 1, GID: 4242}}) || !reflect.DeepEqual(m.Map.In, []int32{0, 1}) {
		t.Fatalf("native peer map content %+v", m.Map)
	}
	got, err := EncodeMDSMapMessage(m.FSID, m.RawMap, m.MapFSName, wire.DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	sameNativeFrame(t, "mdsmap-peer", got, header, native.Front)
}

// Regenerate with the matching image and CEPH_MSGR_NATIVE_CEPH as described
// in tools/mds_rank_native_encoder.py. Keep the final JSON line only.
func rankVectors(t *testing.T, family string) map[string]mdsPeerVector {
	t.Helper()
	dir := "testdata"
	commit := "7f793731f1b39eb4f465e960113d2363c311b964"
	image := "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9"
	if family == "umbrella" {
		dir = filepath.Join(dir, family)
		commit = "8d786039e2c281d4fabce0ca5097a5873a169fc7"
		image = "quay.io/ceph/ceph:v21.2.2@sha256:f2b9ba5d37f385a605906d879ff33f680efcd7293f32739305e589a5a3cfdefb"
	}
	var proof struct {
		Family    string                   `json:"ceph_release"`
		Commit    string                   `json:"ceph_commit"`
		Image     string                   `json:"image"`
		Canonical bool                     `json:"canonical_message_encode_verified"`
		Decoder   bool                     `json:"native_payload_decoder_verified"`
		Loader    bool                     `json:"matching_native_loader_verified"`
		Fixtures  map[string]mdsPeerVector `json:"fixtures"`
	}
	raw, err := os.ReadFile(filepath.Join(dir, "mds-rank-native-provenance.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	if proof.Family != family || proof.Commit != commit || proof.Image != image ||
		!proof.Canonical || !proof.Decoder || !proof.Loader || len(proof.Fixtures) != 11 ||
		proof.Fixtures["metrics"].Type != ceph.MDSMetricsMessage || proof.Fixtures["scrub"].Type != ceph.MDSScrubMessage {
		t.Fatal(family, "rank service provenance")
	}
	return proof.Fixtures
}

// Both SDKs encode the same client. Only the 3/1 body appends subvolume
// and rank metrics. The Go sender always emits the native 1/1 prefix.
func checkRankMetrics(t *testing.T, ref, newer message.Message, got *cephmds.RankMetrics) {
	t.Helper()
	if ref.Version != 1 || ref.CompatVersion != 1 || len(ref.Front) < 22 || ref.Front[0] != 1 || ref.Front[1] != 1 {
		t.Fatal("reference metrics envelope")
	}
	clients := ref.Front[18:]
	if !bytes.Equal(clients[:4], []byte{1, 0, 0, 0}) || got == nil || got.Sequence != 53 || got.Rank != 1 || !bytes.Equal(got.Clients, clients) {
		t.Fatal("rank metrics prefix or client map differs")
	}
	var sub, rank, body, front wire.Encoder
	sub.String("/volumes/test")
	for _, n := range []uint64{17, 29, 0, 0, 0, 0, 0, 8192, 3072} {
		sub.U64(n)
	}
	rank.U64(41)
	rank.U64(73)
	body.Raw(ref.Front[6:])
	body.U32(1)
	body.Struct(2, 1, sub.Data)
	body.Struct(1, 1, rank.Data)
	front.Struct(3, 1, body.Data)
	if !bytes.Equal(newer.Front, front.Data) {
		t.Fatal("native 3/1 metrics differ from the reference prefix and expected tail")
	}
}

func checkRankVectors(t *testing.T, types map[uint16]bool) {
	t.Helper()
	reference := rankVectors(t, "tentacle")
	umbrella := rankVectors(t, "umbrella")
	for name, v := range reference {
		t.Run(name, func(t *testing.T) {
			native, header := nativePeerMessage(t, name, v)
			newer, newHeader := nativePeerMessage(t, name, umbrella[name])
			p, known, err := DecodePeerMessage(native, 0)
			if err != nil || !known {
				t.Fatalf("%s: %v", name, err)
			}
			if name == "table" && (p.TableRequest == nil || p.TableRequest.Op != -4 || p.TableRequest.ReqID != 37 || p.TableRequest.TID != 91) {
				t.Fatalf("native table identities %+v", p.TableRequest)
			}
			if name == "heartbeat" && (p.Heartbeat == nil || p.Heartbeat.Beat != 7 || p.Heartbeat.Load.RequestRate != 2.5 || len(p.Heartbeat.Imports) != 1 || p.Heartbeat.Imports[0].Load != 1.5) {
				t.Fatalf("native heartbeat %+v", p.Heartbeat)
			}
			got, err := EncodePeerMessage(p, 0)
			if err != nil {
				t.Fatal(err)
			}
			sameNativeFrame(t, name, got, header, native.Front)
			types[v.Type] = true
			other, known, err := DecodePeerMessage(newer, 0)
			if name == "scrub" {
				if newer.Version != 2 || newer.CompatVersion != 2 || !known || !errors.Is(err, cephmds.ErrPeerMessageVersion) {
					t.Fatal("Umbrella scrub admission", err)
				}
				return
			}
			if !known || err != nil || !reflect.DeepEqual(other, p) {
				t.Fatalf("Umbrella %s fields differ: %v", name, err)
			}
			wantFront := newer.Front
			if name == "metrics" {
				checkRankMetrics(t, native, newer, other.RankMetrics)
				if !bytes.Equal(newHeader, header) {
					t.Fatal("MMDSMetrics header changed")
				}
				wantFront = native.Front
			}
			reencoded, err := EncodePeerMessage(other, 0)
			if err != nil {
				t.Fatal(err)
			}
			sameNativeFrame(t, "umbrella/"+name, reencoded, newHeader, wantFront)
		})
	}
	request, _ := nativeServerMessage(t, mdsServerVectors(t), "request-head-v1")
	reply := nativeRequestMessage(t, "mds-request-native-reply-lookup", ceph.ClientReplyMessage, 1)
	for _, msg := range []message.Message{request, reply} {
		p, known, err := DecodePeerMessage(msg, 0)
		if err != nil || !known {
			t.Fatal(msg.Type, err)
		}
		got, err := EncodePeerMessage(p, 0)
		if err != nil || got.Type != msg.Type || got.Version != msg.Version || got.CompatVersion != msg.CompatVersion || got.Transaction != msg.Transaction || !bytes.Equal(got.Front, msg.Front) || !bytes.Equal(got.Data, msg.Data) {
			t.Fatalf("rank client envelope %d: %v", msg.Type, err)
		}
		types[msg.Type] = true
	}
}
