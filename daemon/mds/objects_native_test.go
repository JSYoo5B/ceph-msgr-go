package mds

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

type mdsObjectVector struct {
	Type     uint16 `json:"type"`
	Version  uint16 `json:"version"`
	Compat   uint16 `json:"compat"`
	Priority uint16 `json:"priority"`
	TID      uint64 `json:"tid"`
	Header   string `json:"header_hex"`
	Front    string `json:"front_hex"`
	Middle   string `json:"middle_hex"`
	Data     string `json:"data_hex"`
	Decoded  struct {
		ReqID     string   `json:"reqid"`
		TID       uint64   `json:"tid"`
		ClientInc uint32   `json:"client_inc"`
		Ops       []uint16 `json:"ops"`
	} `json:"decoded"`
}

// mdsObjectVectors loads ../internal/proto/mds/testdata/
// mds-role-osd-native-provenance.json: MOSDOp built by fresh native Ceph
// v20.2.4 (commit 7f793731f1b39eb4f465e960113d2363c311b964) objects as an
// MDS's Objecter builds them, encoded by the canonical Message::encode at
// the MDS role's OSD mask and decoded again by a native MOSDOp whose source
// is mds.1, which derives the request identity. Regenerate on a Linux amd64
// Docker host with copies of tools/mds_role_osd_native_encoder.{py,cc} and
// tools/native_builder.py, native_env.py, ceph_releases.json and
// native_features.{h,py} in a writable directory mounted at /tools and an empty
// /work:
//
//	docker run --rm -v <tools>:/tools -v <work>:/work --entrypoint python3 \
//	  quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9 \
//	  /tools/mds_role_osd_native_encoder.py --work /work --wrapper /tools/mds_role_osd_native_encoder.cc
//
// The last JSON line of its output is the provenance file. Headers are an
// offline MessageFrame projection (sequence 1, ACK 3), not a ProtocolV2
// capture.
func mdsObjectVectors(t *testing.T) map[string]mdsObjectVector {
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
		Fixtures     map[string]mdsObjectVector `json:"fixtures"`
	}
	raw, err := os.ReadFile("../../internal/proto/mds/testdata/mds-role-osd-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || len(proof.Fixtures) != 4 {
		t.Fatal("pinned native provenance missing")
	}
	producers := map[string]string{"mds_role_osd_native_encoder.cc": proof.Wrapper, "mds_role_osd_native_encoder.py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		if prototest.EncoderDigest(t, filepath.Join("..", "..", "tools", path)) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	return proof.Fixtures
}

func mdsObjectHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestMDSObjectRequestsMatchNativeEncoder sends, through one MDS-role OSD
// session against a synthetic OSD, the four requests the native wrapper
// built (a journal append, a dirfrag commit, a backtrace store and a dirfrag
// fetch with incarnation 7) and compares each written MOSDOp with the native
// one: type, versions, priority, the TID the daemon counter assigned (the
// TID a native decoder with source mds.1 puts in the request identity
// mds.1.7:<TID>), and the front and data bytes.
//
//spec:vector MDS daemon object traffic
func TestMDSObjectRequestsMatchNativeEncoder(t *testing.T) {
	vectors := mdsObjectVectors(t)
	// Match the negotiated feature word embedded in the native front.
	fake := &fakeMDSOSD{vectorPeer: true, requests: make(chan message.Message, 8), conns: make(chan *daemontest.FakeMonConn, 4)}
	var dials atomic.Int32
	d := dialTestMDSWithOSD(t, fake, &dials)
	if err := d.SetMessengerName(1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := d.OpenOSD(ctx, osd.Target{ID: 3, Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(s)
	<-fake.conns
	const hash, pool = 0x1234abcd, 2
	mtime := osd.Time{Seconds: 1700000000, Nanoseconds: 5}
	object := func(name string) osd.Object { return osd.Object{Pool: pool, Name: name, Hash: hash} }
	for _, c := range []struct {
		name    string
		request osd.Request
	}{
		{"mds-osd-journal-write", osd.Request{Object: object("200.00000001"), ModificationTime: mtime, Operations: []osd.Operation{
			{Code: osd.Write, Offset: 4194304, Length: 21, Data: []byte("journal entry payload")}}}},
		{"mds-osd-dirfrag-commit", osd.Request{Object: object("10000000000.00000000"), ModificationTime: mtime, Operations: []osd.Operation{
			{Code: osd.Create},
			{Code: osd.SetOmapHeader, Omap: cephosd.OmapInput{Header: []byte("fnode\x00\x01")}},
			{Code: osd.SetOmapValues, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{{Key: "a_head", Value: []byte("A")}, {Key: "c_head", Value: []byte("CC")}}}},
			{Code: osd.RemoveOmapKeys, Omap: cephosd.OmapInput{Keys: []string{"b_head"}}}}}},
		{"mds-osd-backtrace-store", osd.Request{Object: object("10000000001.00000000"), ModificationTime: mtime, Operations: []osd.Operation{
			{Code: osd.SetXattr, Data: []byte("\x05\x04backtrace"), Xattr: osd.XattrInput{Name: "parent"}}}}},
		{"mds-osd-dirfrag-fetch", osd.Request{Object: object("10000000000.00000000"), Operations: []osd.Operation{
			{Code: osd.GetOmapHeader, Omap: cephosd.OmapInput{MaxOutputBytes: 4096}},
			{Code: osd.GetOmapValues, Omap: cephosd.OmapInput{MaxEntries: 16, MaxOutputBytes: 4096}},
			{Code: osd.GetXattr, Xattr: osd.XattrInput{Name: "parent", MaxOutputBytes: 4096}}}}},
	} {
		v, ok := vectors[c.name]
		if !ok {
			t.Fatal("missing native vector", c.name)
		}
		header := mdsObjectHex(t, v.Header)
		native, err := transport.DecodeMessage(transport.Frame{Tag: transport.Message, Segments: [][]byte{header, mdsObjectHex(t, v.Front), nil, mdsObjectHex(t, v.Data)}})
		if err != nil || native.Type != ceph.OSDOpMessage || native.Transaction != v.TID || v.Middle != "" ||
			v.Decoded.ReqID != fmt.Sprintf("mds.1.7:%d", v.TID) || v.Decoded.TID != v.TID || v.Decoded.ClientInc != 7 || len(v.Decoded.Ops) != len(c.request.Operations) {
			t.Fatal("native vector", c.name, native, err, v.Decoded)
		}
		for i, op := range c.request.Operations {
			if uint16(op.Code) != v.Decoded.Ops[i] {
				t.Fatal("operation", c.name, i, op.Code, v.Decoded.Ops[i])
			}
		}
		c.request.ClientIncarnation, c.request.MapEpoch = 7, 11
		// The request stays pending: no reply is sent, and Close ends it.
		go func() { _, _ = s.Request(ctx, c.request) }()
		var got message.Message
		select {
		case got = <-fake.requests:
		case <-time.After(5 * time.Second):
			t.Fatal("no request", c.name)
		}
		if got.Type != native.Type || got.Version != native.Version || got.CompatVersion != native.CompatVersion || got.Priority != native.Priority ||
			got.Transaction != native.Transaction || !bytes.Equal(got.Front, native.Front) || !bytes.Equal(got.Data, native.Data) {
			t.Fatalf("%s differs from the native encoding (TID %d, native %d):\n go     %x\n native %x\n go data     %x\n native data %x",
				c.name, got.Transaction, native.Transaction, got.Front, native.Front, got.Data, native.Data)
		}
	}
}
