package osd

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	c "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// The native producer emits the opaque nested structures independently.
// None of the expected values depend on the Go decoder.
//
//spec:vector OSD daemon recovery and backfill
func TestRecoveryNative(t *testing.T) {
	var proof struct {
		Commit       string                   `json:"ceph_commit"`
		Image        string                   `json:"image"`
		Architecture string                   `json:"build_architecture"`
		Wrapper      string                   `json:"wrapper_sha256"`
		Driver       string                   `json:"build_driver_sha256"`
		Bootstrap    map[string]string        `json:"bootstrap_sources_sha256"`
		Fixtures     map[string]peeringVector `json:"fixtures"`
		Large        string                   `json:"large_sha256"`
		Structures   map[string]string        `json:"structures"`
	}
	raw, err := os.ReadFile("testdata/osd-role-recovery-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("recovery provenance", err)
	}
	if proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" || proof.Architecture != "x86_64" || proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" || len(proof.Fixtures) != 28 {
		t.Fatal("unexpected recovery source, image, architecture or fixture count")
	}
	inputs := map[string]string{"osd_role_recovery_native_encoder.cc": proof.Wrapper, "osd_role_recovery_native_encoder.py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		inputs[path] = proof.Bootstrap[path]
	}
	for name, want := range inputs {
		if prototest.TentacleEncoderDigest(t, filepath.Join("..", "..", "..", "tools", name)) != want {
			t.Fatal("producer differs", name)
		}
	}
	p := peeringProof{vectors: proof.Fixtures}
	pg := c.SPGID{PG: ceph.PGID{Seed: 3, Pool: 6}, Shard: 2}
	from := ceph.PGShard{OSD: 7, Shard: 1}
	obj := c.HObject{Name: "partial", Snap: ^uint64(1), Hash: 9, Pool: 6}
	info := peeringHex(t, proof.Structures["info"])
	batch := c.RecoveryBatch{PG: pg, MapEpoch: 51, MinEpoch: 49, From: from}
	next := c.RecoveryProgress{DataTo: 1024, OmapTo: "b"}
	checkNativeRecovery(t, p.message(t, "pull"), c.OSDPGPull{RecoveryBatch: batch, Pulls: []c.RecoveryPull{{Object: obj, Info: info, Progress: next}}}, EncodeOSDPGPull, DecodeOSDPGPull)
	checkNativeRecovery(t, p.message(t, "reply"), c.OSDPGPushReply{RecoveryBatch: batch, Objects: []c.HObject{obj}}, EncodeOSDPGPushReply, DecodeOSDPGPushReply)
	objects := []c.RecoveryObject{{Object: obj, Version: ceph.EVersion{Epoch: 41, Version: 24}}}
	checkNativeRecovery(t, p.message(t, "delete"), c.OSDPGRecoveryDelete{RecoveryBatch: batch, Objects: objects}, EncodeOSDPGRecoveryDelete, DecodeOSDPGRecoveryDelete)
	checkNativeRecovery(t, p.message(t, "deleted"), c.OSDPGRecoveryDeleteReply{PG: pg, From: from, MapEpoch: 51, MinEpoch: 49, Objects: objects}, EncodeOSDPGRecoveryDeleteReply, DecodeOSDPGRecoveryDeleteReply)
	checkNativeRecovery(t, p.message(t, "remove"), c.OSDPGBackfillRemove{PG: pg, MapEpoch: 51, Objects: objects}, EncodeOSDPGBackfillRemove, DecodeOSDPGBackfillRemove)
	for op := range uint32(4) {
		v := c.OSDRecoveryReserve{PG: pg, QueryEpoch: 49, Op: op, Priority: 12}
		checkNativeRecovery(t, p.message(t, fmt.Sprintf("recovery-slot%d", op)), v, EncodeOSDRecoveryReserve, DecodeOSDRecoveryReserve)
	}
	for op := range uint32(6) {
		v := c.OSDBackfillReserve{PG: pg, QueryEpoch: 49, Op: op, Priority: 12, PrimaryBytes: 513, ShardBytes: 77}
		checkNativeRecovery(t, p.message(t, fmt.Sprintf("backfill-slot%d", op)), v, EncodeOSDBackfillReserve, DecodeOSDBackfillReserve)
		v.Legacy = true
		m := p.message(t, fmt.Sprintf("legacy-slot%d", op))
		legacy, err := EncodeOSDBackfillReserve(v, 1024)
		if err != nil || !bytes.Equal(legacy.Front, m.Front) {
			t.Fatal("legacy reservation", op, err)
		}
		v.Op = min(op, 2)
		v.PrimaryBytes = 0
		v.ShardBytes = 0
		checkNativeRecovery(t, m, v, EncodeOSDBackfillReserve, DecodeOSDBackfillReserve)
	}
	meta := c.RecoveryPush{Object: obj, Info: info, Data: []byte{}, OmapHeader: []byte("header"), Attributes: []c.RecoveryEntry{{Key: "test", Value: []byte("value")}}, Before: c.RecoveryProgress{First: true}, After: c.RecoveryProgress{First: true}}
	checkNativeRecovery(t, p.message(t, "metadata"), c.OSDPGPush{RecoveryBatch: batch, Pushes: []c.RecoveryPush{meta}}, EncodeOSDPGPush, DecodeOSDPGPush)
	meta.OmapHeader = nil
	meta.Attributes = nil
	meta.Omap = []c.RecoveryEntry{{Key: "large", Value: make([]byte, 8<<20)}}
	large, err := EncodeOSDPGPush(c.OSDPGPush{RecoveryBatch: batch, Pushes: []c.RecoveryPush{meta}}, 9<<20)
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(large.Front)) != proof.Large {
		t.Fatal("large push", err)
	}
	if _, err := DecodeOSDPGPush(large, 9<<20); err != nil {
		t.Fatal(err)
	}
	batch.Cost = 300
	part := c.RecoveryPush{Object: obj, Version: ceph.EVersion{Epoch: 41, Version: 24}, Data: []byte("ab"), Included: []c.RecoveryExtent{{Offset: 500, Length: 2}}, OmapHeader: []byte{}, Omap: []c.RecoveryEntry{{Key: "a", Value: []byte("v")}}, Info: info, Before: c.RecoveryProgress{First: true}, After: next}
	checkNativeRecovery(t, p.message(t, "push"), c.OSDPGPush{RecoveryBatch: batch, Pushes: []c.RecoveryPush{part}}, EncodeOSDPGPush, DecodeOSDPGPush)
	for op := uint32(1); op <= 2; op++ {
		v := c.OSDPGScan{Op: op, PG: pg, From: from, MapEpoch: 51, QueryEpoch: 49, Begin: obj, End: c.HObject{Max: true, Pool: -1 << 63}, Digest: []byte{}}
		if op == 2 {
			v.Digest = make([]byte, 4)
		}
		checkNativeRecovery(t, p.message(t, fmt.Sprintf("scan%d", op)), v, EncodeOSDPGScan, DecodeOSDPGScan)
	}
	for op := uint32(2); op <= 4; op++ {
		v := c.OSDPGBackfill{Op: op, PG: pg, MapEpoch: 51, QueryEpoch: 49, Last: obj, LegacyStats: peeringHex(t, proof.Structures["legacy"]), Stats: peeringHex(t, proof.Structures["stats"])}
		checkNativeRecovery(t, p.message(t, fmt.Sprintf("backfill%d", op)), v, EncodeOSDPGBackfill, DecodeOSDPGBackfill)
	}
}

func checkNativeRecovery[T any](t *testing.T, m message.Message, want T, encode func(T, uint32) (message.Message, error), decode func(message.Message, uint32) (T, error)) {
	t.Helper()
	limit := uint32(osdPeerMessageHeader + len(m.Front) + len(m.Data))
	got, err := decode(m, limit)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("native type %d: %#v %v", m.Type, got, err)
	}
	out, err := encode(want, limit)
	if err != nil || out.Type != m.Type || out.Version != m.Version || out.CompatVersion != m.CompatVersion || out.Priority != m.Priority || out.Transaction != m.Transaction || !bytes.Equal(out.Front, m.Front) || !bytes.Equal(out.Data, m.Data) || len(out.Middle) != 0 {
		t.Fatalf("native type %d mismatch: %v", m.Type, err)
	}
}
