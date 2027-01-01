package osd

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
)

// The accepting OSD's client operation envelopes compared with native
// vectors. Regenerate testdata/osd-role-peer-native-provenance.json
// on a Linux amd64 Docker host with the tools directory mounted writable at
// /tools and a cache or empty directory at /work:
//
//	docker run --rm -v <tools>:/tools -v <work>:/work \
//	  quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9 \
//	  python3 /tools/osd_role_peer_native_encoder.py --work /work --wrapper /tools/osd_role_peer_native_encoder.cc
//
// The last JSON line of its output is the provenance file. Every vector
// comes from a fresh native message through Message::encode, decoded again
// natively before it was written, encoded for the Go public-session mask
// (policy.OSDPublicFeatures, 0x2f06040010a0bb36) or, for the older MOSDOp
// forms, for that mask without their selecting bit.

type peerVector struct {
	Type   uint16 `json:"type"`
	Front  string `json:"front_hex"`
	Data   string `json:"data_hex"`
	Header string `json:"header_hex"`
}

func peerVectors(t *testing.T) map[string]peerVector {
	t.Helper()
	var proof struct {
		Commit       string                `json:"ceph_commit"`
		Image        string                `json:"image"`
		Architecture string                `json:"build_architecture"`
		Wrapper      string                `json:"wrapper_sha256"`
		Driver       string                `json:"build_driver_sha256"`
		Bootstrap    map[string]string     `json:"bootstrap_sources_sha256"`
		Canonical    bool                  `json:"canonical_message_encode_verified"`
		Decoder      bool                  `json:"native_payload_decoder_verified"`
		Loader       bool                  `json:"matching_native_loader_verified"`
		Features     string                `json:"osd_public_session_features"`
		Fixtures     map[string]peerVector `json:"fixtures"`
	}
	raw, err := os.ReadFile(filepath.Join("testdata", "osd-role-peer-native-provenance.json"))
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || proof.Features != "0x2f06040010a0bb36" {
		t.Fatal("pinned native provenance missing")
	}
	producers := map[string]string{"osd_role_peer_native_encoder.cc": proof.Wrapper, "osd_role_peer_native_encoder.py": proof.Driver}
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

func peerHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func peerMessage(t *testing.T, vectors map[string]peerVector, name string) message.Message {
	t.Helper()
	v, ok := vectors[name]
	if !ok {
		t.Fatal("missing native vector", name)
	}
	m, err := message.Decode([][]byte{peerHex(t, v.Header)})
	if err != nil || m.Type != v.Type || m.Priority != 127 {
		t.Fatal("native envelope", name, m, err)
	}
	m.Front, m.Data = peerHex(t, v.Front), peerHex(t, v.Data)
	return m
}

func extentUnion(offset, length uint64) (u [cephosd.OperationUnionSize]byte) {
	binary.LittleEndian.PutUint64(u[0:], offset)
	binary.LittleEndian.PutUint64(u[8:], length)
	return u
}

const (
	nativeOnDisk   = 0x4
	nativeAck      = 0x1
	nativeRead     = 0x10
	nativeWrite    = 0x20
	nativeRetry    = 0x8
	nativeRetVec   = 0x4000000
	nativeClientOp = nativeWrite | nativeRead | nativeOnDisk | nativeRetVec
)

// TestServerRequestDecodesNative decodes the native MOSDOp vectors: the
// replicated request in its 9/3 and 8/3 forms, the shard request with an
// explicit request ID, and the refusal of 7/3 and 6/3.
//
//spec:vector OSD daemon client operation traffic
func TestServerRequestDecodesNative(t *testing.T) {
	vectors := peerVectors(t)
	for _, name := range []string{"op-v9", "op-v8"} {
		m := peerMessage(t, vectors, name)
		r, err := DecodeServerRequest(m, 0)
		if err != nil {
			t.Fatal(name, err)
		}
		if m.Transaction != 0x1122 || r.PG != (PG{Pool: 5, Seed: 0x15}) || r.Shard != -1 || r.Hash != 0x8c3d2115 || r.MapEpoch != 77 ||
			r.Flags != nativeClientOp || r.ReqID != (ReqID{Inc: 7}) || r.ClientInc != 7 || r.MTimeSeconds != 1700000000 ||
			r.MTimeNanoseconds != 123456789 || r.Locator != (cephosd.Locator{Pool: 5, Namespace: "ns", Hash: -1}) || r.Object != "go-obj" ||
			r.SnapID != cephosd.NoSnap || r.SnapSeq != 3 || len(r.Snaps) != 2 || r.Snaps[0] != 3 || r.Snaps[1] != 2 || r.RetryAttempt != 0 {
			t.Fatalf("%s: %+v", name, r)
		}
		if r.Features&(1<<12) == 0 || len(r.Operations) != 3 || r.Operations[0].Code != ceph.OSDOpWrite || r.Operations[0].Union != extentUnion(4096, 5) ||
			string(r.Operations[0].Payload) != "hello" || r.Operations[1].Code != ceph.OSDOpRead || r.Operations[1].Union != extentUnion(0, 16) ||
			r.Operations[2].Code != ceph.OSDOpStat || len(r.Operations[2].Payload) != 0 {
			t.Fatalf("%s operations: %+v", name, r.Operations)
		}
		if name == "op-v9" && !bytes.Equal(r.OTEL, []byte{1, 1, 1, 0, 0, 0, 0}) || name == "op-v8" && r.OTEL != nil {
			t.Fatalf("%s OTEL %x", name, r.OTEL)
		}
		if got := r.EffectiveReqID(8, 4100, m.Transaction); got != (ReqID{NameType: 8, NameNum: 4100, TID: 0x1122, Inc: 7}) {
			t.Fatal("effective request ID", got)
		}
	}
	m := peerMessage(t, vectors, "op-v9-shard")
	r, err := DecodeServerRequest(m, 0)
	if err != nil || r.PG != (PG{Pool: 6, Seed: 3}) || r.Shard != 2 || r.Flags != nativeRead|nativeRetry || r.RetryAttempt != 2 ||
		r.ReqID != (ReqID{NameType: 4, NameNum: 3, TID: 0x77, Inc: 4}) || r.Locator.Key != "lockey" || len(r.Operations) != 1 ||
		r.Operations[0].Union != extentUnion(8192, 4096) {
		t.Fatalf("shard request %+v %v", r, err)
	}
	if got := r.EffectiveReqID(8, 4100, m.Transaction); got != r.ReqID {
		t.Fatal("an explicit request ID is kept", got)
	}
	for _, name := range []string{"op-v7", "op-v6"} {
		if _, err := DecodeServerRequest(peerMessage(t, vectors, name), 0); !errors.Is(err, ErrRequestVersion) {
			t.Fatal(name, err)
		}
	}
}

// TestServerEncodersMatchNative encodes every message the accepting OSD
// sends from the values the native producer used and compares front and
// data with the native vector byte for byte; it decodes what a client
// sends.
//
//spec:vector OSD daemon client operation traffic
func TestServerEncodersMatchNative(t *testing.T) {
	vectors := peerVectors(t)
	replyOps := func(read, stat []byte) []cephosd.ReplyOperation {
		return []cephosd.ReplyOperation{{Code: ceph.OSDOpWrite, Union: extentUnion(4096, 5)}, {Code: ceph.OSDOpRead, Union: extentUnion(0, 16), Output: read},
			{Code: ceph.OSDOpStat, Output: stat}}
	}
	at := Version{Epoch: 78, Version: 1234}
	begin := cephosd.PGCursor{Object: "a", Hash: 0x15, Pool: 5, Namespace: "ns", Snap: cephosd.NoSnap}
	end := cephosd.PGCursor{Object: "z", Hash: 0x80000015, Pool: 5, Namespace: "ns", Snap: cephosd.NoSnap}
	backoff := func(op uint8) Backoff {
		return Backoff{PG: PG{Pool: 5, Seed: 0x15}, Shard: -1, MapEpoch: 77, Op: op, ID: 0x3344, Begin: begin, End: end}
	}
	cases := map[string]func() (message.Message, error){
		"reply-v8": func() (message.Message, error) {
			return EncodeServerReply(ServerReply{Object: "go-obj", PG: PG{Pool: 5, Seed: 0x15}, Flags: nativeWrite | nativeRead | nativeRetVec | nativeAck | nativeOnDisk,
				BadReplayVersion: at, MapEpoch: 78, Operations: replyOps([]byte("0123456789abcdef"), bytes.Repeat([]byte{0x5a}, 16)),
				ReplayVersion: at, UserVersion: 1234}, 0x1122, 0)
		},
		"reply-v8-enoent": func() (message.Message, error) {
			ops := replyOps(nil, nil)
			ops[0].Result = -2
			return EncodeServerReply(ServerReply{Object: "go-obj", PG: PG{Pool: 5, Seed: 0x15}, Flags: nativeWrite | nativeRead | nativeRetVec | nativeRetry | nativeAck | nativeOnDisk,
				Result: -2, BadReplayVersion: Version{Epoch: 70, Version: 1200}, MapEpoch: 79, Operations: ops, RetryAttempt: 2, UserVersion: 1200}, 0x1122, 0)
		},
		"reply-v8-redirect": func() (message.Message, error) {
			return EncodeServerReply(ServerReply{Object: "go-obj", PG: PG{Pool: 5, Seed: 0x15}, Flags: nativeWrite | nativeRead | nativeRetVec | nativeAck,
				MapEpoch: 80, Operations: replyOps(nil, nil), Redirect: &Redirect{Locator: cephosd.Locator{Pool: 9, Namespace: "ns2", Hash: -1}, Object: "other-obj"}}, 0x1122, 0)
		},
		"backoff-block":   func() (message.Message, error) { return EncodeBackoff(backoff(cephosd.BackoffBlock), 0) },
		"backoff-unblock": func() (message.Message, error) { return EncodeBackoff(backoff(cephosd.BackoffUnblock), 0) },
		"watch-notify": func() (message.Message, error) {
			return EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventNotify, Cookie: 0xc00c1e, Version: 1234, NotifyID: 0x9001, Payload: []byte("ping"), NotifierGlobalID: 4123}, 0)
		},
		"watch-complete": func() (message.Message, error) {
			return EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Cookie: 0xc00c1e, Version: 1234, NotifyID: 0x9001, ReturnCode: -110, NotifierGlobalID: 4123,
				Replies: []cephosd.NotifyReply{{NotifyIdentity: cephosd.NotifyIdentity{GlobalID: 4123, Cookie: 0xc00c1e}, Data: []byte("pong")}, {NotifyIdentity: cephosd.NotifyIdentity{GlobalID: 4124, Cookie: 7}}},
				Missed:  []cephosd.NotifyIdentity{{GlobalID: 4200, Cookie: 9}}}, 0)
		},
		"watch-disconnect": func() (message.Message, error) {
			return EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventDisconnect, Cookie: 0xc00c1e}, 0)
		},
		"command-reply": func() (message.Message, error) {
			return command.CommandReplyFor(ceph.TellCommandMessage, 0x55, ceph.Result{Code: -13, Message: "permission denied", Data: []byte("out")}, 1<<20)
		},
		"osdmap": func() (message.Message, error) {
			return maps.EncodeOSDMessage(cephmaps.OSDMessage{FSID: [16]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff},
				OldestMap: 60, NewestMap: 80, IncrementalMaps: []cephmaps.OSDBlob{{Epoch: 79, Data: []byte("incremental-79")}}, FullMaps: []cephmaps.OSDBlob{{Epoch: 80, Data: []byte("full-map-80")}}}, 0)
		},
	}
	for name, encode := range cases {
		native := peerMessage(t, vectors, name)
		got, err := encode()
		if err != nil {
			t.Fatal(name, err)
		}
		if got.Type != native.Type || got.Version != native.Version || got.CompatVersion != native.CompatVersion || got.Priority != native.Priority ||
			!bytes.Equal(got.Front, native.Front) || !bytes.Equal(got.Data, native.Data) {
			t.Fatalf("%s differs from native\n go     %x | %x\n native %x | %x", name, got.Front, got.Data, native.Front, native.Data)
		}
		if got.Type == ceph.OSDOpReplyMessage {
			a, aErr := DecodeReplyV8(got, 0)
			b, bErr := DecodeReplyV8(native, 0)
			var want error
			if name == "reply-v8-redirect" {
				want = cephosd.ErrRedirect
			}
			if !errors.Is(aErr, want) || !errors.Is(bErr, want) || !reflect.DeepEqual(a, b) {
				t.Fatalf("%s decoded Go %+v (%v), native %+v (%v)", name, a, aErr, b, bErr)
			}
		}
		if name == "reply-v8" || name == "command-reply" {
			if got.Transaction != native.Transaction {
				t.Fatal(name, "TID", got.Transaction, native.Transaction)
			}
		}
	}
	ack, err := DecodeBackoff(peerMessage(t, vectors, "backoff-ack"), 0)
	if err != nil || ack.Op != cephosd.BackoffAckBlock || ack.ID != 0x3344 || ack.PG != (PG{Pool: 5, Seed: 0x15}) || ack.Shard != -1 || ack.MapEpoch != 77 ||
		ack.Begin.Object != "a" || ack.End.Hash != 0x80000015 {
		t.Fatal("native ACK_BLOCK", ack, err)
	}
	received := peerMessage(t, vectors, "command")
	c, err := command.DecodeMgrCommandRequest(received, 1<<20)
	if err != nil || received.Transaction != 0x55 || len(c.Command) != 1 || c.Command[0] != `{"prefix": "version"}` || string(received.Data) != "in" || c.FSID[1] != 0x11 {
		t.Fatal("native MCommand", c, err)
	}
}
