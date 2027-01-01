package osd

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func wireLiteral(t testing.TB, text string) []byte {
	t.Helper()
	data, err := hex.DecodeString(strings.ReplaceAll(text, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return data
}
func nativeV6Message(t *testing.T, name string) message.Message {
	t.Helper()
	header := oracleBytes(t, name+".header")
	m, err := message.Decode([][]byte{
		header, oracleBytes(t, name+".front"), nil, oracleBytes(t, name+".data"),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Sequence and ACK are explicit offline inputs in native MessageFrame,
	// not evidence of a real session or a server acknowledging these requests.
	if m.Sequence != 1 || m.Transaction != 77 || m.AckSequence != 3 || m.Priority != 127 || m.Version != 6 || !bytes.Equal(m.Segments()[0], header) {
		t.Fatal("native v6 envelope differs from Go header serialization", m)
	}
	return m
}

func encodeCompoundRequest(version uint16, r Request, features uint64) (message.Message, error) {
	routed := RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 0x44}, Shard: -1}
	switch version {
	case 6:
		return EncodeRequest(r, features, wire.DefaultLimit)
	case 8:
		return EncodeRequestV8(routed, features, wire.DefaultLimit)
	case 9:
		return EncodeRequestV9(routed, features, wire.DefaultLimit)
	}
	return message.Message{}, fmt.Errorf("unsupported request version %d", version)
}
func loadCompoundProof(t *testing.T, suite string) checksumCompoundNativeProof {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", suite+"-native-provenance.json"))
	if err != nil {
		t.Fatal("read native compound request proof", err)
	}
	var proof checksumCompoundNativeProof
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	return proof
}
func checkCompoundSource(t *testing.T, p checksumCompoundNativeProof, count int, producer string) {
	t.Helper()
	if p.Archive != "f2144fc4375532342657dc531e256f04aab51ad35e46beec6d6b940eeccbbc1d" || p.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" || p.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" || p.Architecture != "x86_64" || !p.Canonical || !p.Decoder || !p.Header || p.SDK.Option != "WITH_JAEGER=OFF" || p.SDK.HaveJaeger || len(p.Fixtures) != count {
		t.Fatal("native source/SDK/canonical proof is incomplete")
	}
	if !strings.Contains(p.Loader, "libceph-common.so.2 => /native-cache/work/build/lib/libceph-common.so.2") {
		t.Fatal("native loader does not bind the owned amd64 ceph-common")
	}
	start, startErr := time.Parse(time.RFC3339Nano, p.Execution.Start)
	end, endErr := time.Parse(time.RFC3339Nano, p.Execution.End)
	if startErr != nil || endErr != nil || !end.After(start) || strings.TrimSpace(p.Execution.Name) == "" || p.Execution.Profile != "fresh-amd64-native-offline-pinned-20.2.4" || p.Execution.ExitCode == nil || *p.Execution.ExitCode != 0 || p.Execution.ContainerExists == nil || *p.Execution.ContainerExists {
		t.Fatal("native execution/owned-container cleanup proof is incomplete")
	}
	for _, hash := range []string{p.Archive, p.Config, p.Cache, p.Binary, p.Library, p.Compiler, p.BuildLog} {
		raw, err := hex.DecodeString(hash)
		if err != nil || len(raw) != 32 {
			t.Fatal("missing actual native build digest")
		}
	}
	checkOSDBootstrap(t, p.Bootstrap)
	for file, want := range map[string]string{producer + ".cc": p.Wrapper, producer + ".py": p.Driver} {
		if prototest.EncoderDigest(t, filepath.Join("..", "..", "..", "tools", file)) != want {
			t.Fatal("native producer/shared build source differs from proof", file)
		}
	}
	paths := []string{"src/messages/MOSDOp.h", "src/osdc/Objecter.h", "src/include/rados.h", "src/include/ceph_features.h", "src/msg/Message.h", "src/msg/Message.cc", "src/msg/async/frames_v2.h", "src/common/tracer.h"}
	if len(p.Sources) != len(paths) || len(p.Submodules) < 8 {
		t.Fatal("native source/submodule provenance closure is incomplete")
	}
	for _, path := range paths {
		raw, err := hex.DecodeString(p.Sources[path])
		if err != nil || len(raw) != 32 {
			t.Fatal("missing native codec digest", path)
		}
	}
}
