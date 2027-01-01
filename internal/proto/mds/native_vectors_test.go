package mds

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func readMDSProof(t testing.TB, family, kind string, proof any) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", family, "mds-"+kind+"-native-provenance.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, proof); err != nil {
		t.Fatal(err)
	}
}

type mdsVector struct {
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

// The daemon suites store all segments in their receipts. Peer and rank
// use the multi-release builder, including for the retained Tentacle pin.
func daemonVectors(t *testing.T, family, kind string, count int) map[string]mdsVector {
	t.Helper()
	var proof struct {
		Family       string               `json:"ceph_release"`
		Suite        string               `json:"suite"`
		Producer     string               `json:"producer"`
		Commit       string               `json:"ceph_commit"`
		Image        string               `json:"image"`
		Architecture string               `json:"build_architecture"`
		Wrapper      string               `json:"wrapper_sha256"`
		Driver       string               `json:"build_driver_sha256"`
		Bootstrap    map[string]string    `json:"bootstrap_sources_sha256"`
		Canonical    bool                 `json:"canonical_message_encode_verified"`
		Decoder      bool                 `json:"native_payload_decoder_verified"`
		Loader       bool                 `json:"matching_native_loader_verified"`
		Fixtures     map[string]mdsVector `json:"fixtures"`
	}

	dir, producer := "", "20.2.4"
	commit := "7f793731f1b39eb4f465e960113d2363c311b964"
	image := "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9"
	if family == "umbrella" {
		dir, producer = family, family
		commit = "8d786039e2c281d4fabce0ca5097a5873a169fc7"
		image = "quay.io/ceph/ceph:v21.2.2@sha256:f2b9ba5d37f385a605906d879ff33f680efcd7293f32739305e589a5a3cfdefb"
	}
	readMDSProof(t, dir, kind, &proof)
	if proof.Suite != "mds_"+kind || proof.Family != family || proof.Producer != producer || proof.Commit != commit || proof.Image != image {
		t.Fatalf("%s %s: unexpected native producer", family, kind)
	}
	if proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || len(proof.Fixtures) != count {
		t.Fatalf("%s %s: missing native evidence", family, kind)
	}
	digest := prototest.EncoderDigest
	if kind == "rank" || kind == "peer" {
		digest = prototest.MultiReleaseEncoderDigest
	}
	stem := "mds_" + kind + "_native_encoder"
	producers := map[string]string{stem + ".cc": proof.Wrapper, stem + ".py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		if digest(t, filepath.Join("..", "..", "..", "tools", path)) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	return proof.Fixtures
}

func mdsRoleHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (v mdsVector) frame(t *testing.T, name string) (message.Message, []byte) {
	t.Helper()
	header := mdsRoleHex(t, v.Header)
	m, err := message.Decode([][]byte{header, mdsRoleHex(t, v.Front), mdsRoleHex(t, v.Middle), mdsRoleHex(t, v.Data)})
	if err != nil || m.Type != v.Type || m.Version != v.Version || m.CompatVersion != v.Compat || m.Priority != v.Priority ||
		m.Transaction != v.TID || m.Sequence != 1 || m.AckSequence != 3 || !bytes.Equal(header, m.Segments()[0]) {
		t.Fatal("native envelope", name, m, err)
	}
	return m, header
}
