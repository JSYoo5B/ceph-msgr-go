package osd

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Regenerate with the scrub native driver in the pinned disposable SDK.
// Compare each direction against independent values. No decoded Go field
// feeds the Go encoder.
func TestOSDScrubMatchesNative(t *testing.T) {
	var proof struct {
		Commit    string                   `json:"ceph_commit"`
		Wrapper   string                   `json:"wrapper_sha256"`
		Driver    string                   `json:"build_driver_sha256"`
		Bootstrap map[string]string        `json:"bootstrap_sources_sha256"`
		Fixtures  map[string]peeringVector `json:"fixtures"`
	}
	raw, err := os.ReadFile("testdata/osd-role-scrub-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil || proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" || len(proof.Fixtures) != 8 {
		t.Fatal("scrub provenance", err)
	}
	inputs := map[string]string{"osd_role_scrub_native_encoder.cc": proof.Wrapper, "osd_role_scrub_native_encoder.py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		inputs[path] = proof.Bootstrap[path]
	}
	for path, want := range inputs {
		if prototest.MultiReleaseEncoderDigest(t, filepath.Join("..", "..", "..", "tools", path)) != want {
			t.Fatal("scrub producer differs", path)
		}
	}
	p := peeringProof{vectors: proof.Fixtures}
	// Construct pre-Tentacle forms from the native Tentacle vectors.
	// These are refusal tests, not evidence from an older live peer.
	reserve := p.message(t, fmt.Sprintf("reserve%d", cephosd.ScrubRequest))
	reserve.Version = 1
	reserve.Front = reserve.Front[:len(reserve.Front)-5] // no nonce or wait flag
	r, err := DecodeOSDScrubReserve(reserve, 1<<20)
	checkOldOSDRefusal(t, err, "header 1/1", "Reef")
	if !reflect.ValueOf(r).IsZero() {
		t.Fatal("returned a partial scrub reservation")
	}
	pg := cephosd.SPGID{PG: ceph.PGID{Seed: 3, Pool: 6}, Shard: 2}
	from := ceph.PGShard{OSD: 7, Shard: 1}
	for op := cephosd.ScrubRequest; op <= cephosd.ScrubReject; op++ {
		v := cephosd.OSDScrubReserve{PG: pg, MapEpoch: 51, Op: op, From: from, Nonce: 0xabcdef01, WaitForResources: op == cephosd.ScrubRequest}
		if op == cephosd.ScrubGrant {
			v.Nonce = 0
		}
		checkScrubVector(t, p.message(t, fmt.Sprintf("reserve%d", op)), v, EncodeOSDScrubReserve, DecodeOSDScrubReserve)
	}
	v := cephosd.OSDRepScrub{PG: pg, ScrubFrom: ceph.EVersion{Epoch: 41, Version: 21}, ScrubTo: ceph.EVersion{Epoch: 48, Version: 36}, MapEpoch: 51, MinEpoch: 49, Chunky: true, Deep: true, AllowPreemption: true, Priority: -17, HighPriority: true,
		Start: cephosd.HObject{Key: "key", Name: "first", Namespace: "space", Snap: ^uint64(1), Hash: 9, Pool: 6},
		End:   cephosd.HObject{Name: "last", Snap: ^uint64(1), Hash: 11, Pool: 6}}
	checkScrubVector(t, p.message(t, "chunk"), v, EncodeOSDRepScrub, DecodeOSDRepScrub)
	v.Deep, v.HighPriority = false, false
	checkScrubVector(t, p.message(t, "shallow"), v, EncodeOSDRepScrub, DecodeOSDRepScrub)
	for _, name := range []string{"map", "preempted"} {
		data := make([]byte, 42)
		copy(data, []byte{3, 2, 36})
		reply := cephosd.OSDRepScrubMap{PG: pg, MapEpoch: 49, From: from, Preempted: name == "preempted", Map: data}
		checkScrubVector(t, p.message(t, name), reply, EncodeOSDRepScrubMap, DecodeOSDRepScrubMap)
	}
}

func checkScrubVector[T any](t *testing.T, m message.Message, want T, encode func(T, uint32) (message.Message, error), decode func(message.Message, uint32) (T, error)) {
	t.Helper()
	limit := uint32(osdPeerMessageHeader + len(m.Front) + len(m.Data))
	got, err := decode(m, limit)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("decode %+v: %+v %v", want, got, err)
	}
	out, err := encode(want, limit)
	if err != nil || out.Type != m.Type || out.Version != m.Version || out.CompatVersion != m.CompatVersion || out.Transaction != m.Transaction || out.Priority != m.Priority || !bytes.Equal(out.Front, m.Front) || len(out.Middle) != 0 || !bytes.Equal(out.Data, m.Data) {
		t.Fatalf("encode %+v: %+v %v, native %+v", want, out, err, m)
	}
	if _, err := encode(want, limit-1); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("encode limit", err)
	}
	if _, err := decode(m, limit-1); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("decode limit", err)
	}
	for _, alter := range []func(*message.Message){
		func(b *message.Message) { b.Version-- },
		func(b *message.Message) { b.CompatVersion++ },
		func(b *message.Message) { b.Middle = []byte{1} },
		func(b *message.Message) { b.Front = append(bytes.Clone(b.Front), 0) },
		func(b *message.Message) { b.Front = bytes.Clone(b.Front); b.Front[len(b.Front)-1] = 2 },
	} {
		bad := m
		alter(&bad)
		if _, err := decode(bad, limit+1); !errors.Is(err, message.ErrFrame) {
			t.Fatal("malformed scrub accepted", bad, err)
		}
	}
	for n := range len(m.Front) {
		bad := m
		bad.Front = m.Front[:n]
		if _, err := decode(bad, limit); !errors.Is(err, message.ErrFrame) {
			t.Fatal("truncation", n, err)
		}
	}
}

func TestScrubInvalidContent(t *testing.T) {
	if _, err := EncodeOSDScrubReserve(cephosd.OSDScrubReserve{Op: -1}, 1024); !errors.Is(err, cephosd.ErrOSDPeerContent) {
		t.Fatal(err)
	}
	m, err := EncodeOSDScrubReserve(cephosd.OSDScrubReserve{}, 1024)
	if err != nil {
		t.Fatal(err)
	}
	m.Front[len(m.Front)-20] = 4
	if _, err := DecodeOSDScrubReserve(m, 1024); !errors.Is(err, message.ErrFrame) {
		t.Fatal("unknown operation", err)
	}
	m, err = EncodeOSDRepScrub(cephosd.OSDRepScrub{}, 1024)
	if err != nil {
		t.Fatal(err)
	}
	m.Front[len(m.Front)-14] = 0
	if _, err := DecodeOSDRepScrub(m, 1024); !errors.Is(err, message.ErrFrame) {
		t.Fatal("seed", err)
	}
}

func checkOldOSDRefusal(t *testing.T, err error, header, layout string) {
	t.Helper()
	if !errors.Is(err, cephosd.ErrOSDPeerVersion) || !errors.Is(err, wire.ErrVersion) || !errors.Is(err, message.ErrFrame) ||
		!strings.Contains(err.Error(), header) || !strings.Contains(err.Error(), layout) || !strings.Contains(err.Error(), "require_osd_release") {
		t.Fatal("missing peer version or upgrade diagnostic", err)
	}
}
