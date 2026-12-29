package osd

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestOSDStructureVersions compares the opaque replication and peering
// contracts to osd_versions_native_encoder.cc. The raw bytes include
// fields beyond the prefix exposed by the MGR statistics decoder.
func TestOSDStructureVersions(t *testing.T) {
	for _, tc := range []struct {
		family, path            string
		history, stat, recovery byte
		read, reply             byte
	}{
		{"tentacle", "testdata/", 10, 30, 3, 3, 2}, {"umbrella", "testdata/umbrella/", 11, 31, 4, 4, 3},
	} {
		t.Run(tc.family, func(t *testing.T) {
			b, err := os.ReadFile(tc.path + "osd-versions-native-provenance.json")
			if err != nil {
				t.Fatal(err)
			}
			var proof struct {
				Family   string            `json:"ceph_release"`
				Encoded  bool              `json:"native_structure_encode_verified"`
				Decoded  bool              `json:"native_payload_decoder_verified"`
				Fixtures map[string]string `json:"fixtures"`
			}
			if err := json.Unmarshal(b, &proof); err != nil || proof.Family != tc.family || !proof.Encoded || !proof.Decoded || len(proof.Fixtures) != 6 {
				t.Fatal("native OSD structure proof", err)
			}
			for _, item := range []struct {
				name                   string
				version, compat, known byte
			}{{"history", tc.history, 4, pgHistoryVersion}, {"stats", tc.stat, 22, PGStatVersion}} {
				raw := prototest.Hex(t, proof.Fixtures[item.name])
				if len(raw) < 6 || raw[0] != item.version || raw[1] != item.compat {
					t.Fatal(item.name, "native version")
				}
				d := wire.NewDecoder(raw)
				got := codec.RawStructure(d, item.known)
				if d.Done() != nil || !bytes.Equal(got, raw) || osdPeerRaw(item.name, raw, item.known) != nil {
					t.Fatal(item.name, "opaque structure changed")
				}
			}
			raw := prototest.Hex(t, proof.Fixtures["recovery"])
			if len(raw) < 6 || raw[0] != tc.recovery || raw[1] != 1 {
				t.Fatal("native recovery info version")
			}
			checkRecoveryInfo(t, raw)
			checkECRead(t, tc.read, prototest.Hex(t, proof.Fixtures["ec_read"]))
			checkECReadReply(t, tc.reply, prototest.Hex(t, proof.Fixtures["ec_read_reply"]), prototest.Hex(t, proof.Fixtures["ec_read_reply_data"]))
		})
	}
}

// checkRecoveryInfo carries a native ObjectRecoveryInfo in a push and a pull.
// Both known versions arrive unchanged. The next version and a higher compat
// version are refused, and only 3/1 can be sent.
func checkRecoveryInfo(t *testing.T, raw []byte) {
	t.Helper()
	for _, tc := range []struct {
		name            string
		version, compat byte
		received, sent  bool
	}{
		{"native", raw[0], 1, true, raw[0] == 3},
		{"version 2", 2, 1, false, false},
		{"version 5", 5, 1, false, false},
		{"compat 2", raw[0], 2, false, false},
	} {
		info := bytes.Clone(raw)
		info[0], info[1] = tc.version, tc.compat
		push := cephosd.OSDPGPush{Pushes: []cephosd.RecoveryPush{{Object: cephosd.HObject{Name: "partial"}, Info: info}}}
		pull := cephosd.OSDPGPull{Pulls: []cephosd.RecoveryPull{{Object: cephosd.HObject{Name: "partial"}, Info: info}}}
		// Write without the outbound check to act as a stock peer.
		pushed, err := writeBatch(pushHeader, 4096, push.RecoveryBatch, push.Pushes, func(*recoveryBudget, cephosd.RecoveryPush) {}, writePush, &push.Repair)
		if err != nil {
			t.Fatal(err)
		}
		pulled, err := writeBatch(pullHeader, 4096, pull.RecoveryBatch, pull.Pulls, func(*recoveryBudget, cephosd.RecoveryPull) {}, writePull, nil)
		if err != nil {
			t.Fatal(err)
		}
		gotPush, pushErr := DecodeOSDPGPush(pushed, 4096)
		gotPull, pullErr := DecodeOSDPGPull(pulled, 4096)
		if tc.received {
			if pushErr != nil || pullErr != nil || !bytes.Equal(gotPush.Pushes[0].Info, info) || !bytes.Equal(gotPull.Pulls[0].Info, info) {
				t.Fatalf("%s: recovery info not received unchanged: push %v, pull %v", tc.name, pushErr, pullErr)
			}
		} else if !errors.Is(pushErr, wire.ErrVersion) || !errors.Is(pullErr, wire.ErrVersion) {
			t.Fatalf("%s: received: push %v, pull %v", tc.name, pushErr, pullErr)
		}
		_, pushErr = EncodeOSDPGPush(push, 4096)
		_, pullErr = EncodeOSDPGPull(pull, 4096)
		if tc.sent {
			if pushErr != nil || pullErr != nil {
				t.Fatalf("%s: not sent: push %v, pull %v", tc.name, pushErr, pullErr)
			}
		} else if !errors.Is(pushErr, cephosd.ErrOSDPeerContent) || !errors.Is(pullErr, cephosd.ErrOSDPeerContent) {
			t.Fatalf("%s: sent: push %v, pull %v", tc.name, pushErr, pullErr)
		}
	}
}

// checkECRead carries a native ECSubRead in its message. The fields after the
// identity, on Umbrella with the OMAP request, are Rest unchanged. Encoding
// the received value gives the same message.
func checkECRead(t *testing.T, version byte, raw []byte) {
	t.Helper()
	from, tid := ceph.PGShard{OSD: 1, Shard: 0}, uint64(0x6622)
	want := cephosd.OSDECSubOpRead{MapEpoch: 56, MinEpoch: 53, Cost: 4096, Op: cephosd.ECSubRead{Version: version, From: from, TID: tid, Rest: nestedRest(t, raw, version, 2, 11+8)}}
	e := wire.Encoder{}
	encodeSPGID(&e, want.PG)
	e.U32(want.MapEpoch)
	e.Raw(raw)
	e.U32(want.MinEpoch)
	encodeTrace(&e, want.Trace)
	e.U64(want.Cost)
	m, err := osdPeerMessage(ecReadHeader, osdPeerPriorityDefault, 0, &e, nil, nil, 4096)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeOSDECSubOpRead(m, 4096)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("EC read %d/2: %+v, %v", version, got, err)
	}
	if again, err := EncodeOSDECSubOpRead(got, 4096); err != nil || !bytes.Equal(again.Front, m.Front) {
		t.Fatalf("EC read %d/2 encoded: %v", version, err)
	}
}

// checkECReadReply is checkECRead for the ECSubReadReply of a shard, whose
// read buffers are the data segment.
func checkECReadReply(t *testing.T, version byte, raw, data []byte) {
	t.Helper()
	from, tid := ceph.PGShard{OSD: 3, Shard: 2}, uint64(0x6622)
	want := cephosd.OSDECSubOpReadReply{MapEpoch: 56, MinEpoch: 53, Data: data, Op: cephosd.ECSubReadReply{Version: version, From: from, TID: tid, Rest: nestedRest(t, raw, version, 2, 11+8)}}
	e := wire.Encoder{}
	encodeSPGID(&e, want.PG)
	e.U32(want.MapEpoch)
	e.Raw(raw)
	e.U32(want.MinEpoch)
	encodeTrace(&e, want.Trace)
	m, err := osdPeerMessage(ecReadReplyHeader, osdPeerPriorityDefault, 0, &e, nil, data, 4096)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeOSDECSubOpReadReply(m, 4096)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("EC read reply %d/2: %+v, %v", version, got, err)
	}
	if again, err := EncodeOSDECSubOpReadReply(got, 4096); err != nil || !bytes.Equal(again.Front, m.Front) || !bytes.Equal(again.Data, m.Data) {
		t.Fatalf("EC read reply %d/2 encoded: %v", version, err)
	}
}
