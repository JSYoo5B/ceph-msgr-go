package osd

import (
	"bytes"
	"crypto/sha256"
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

func encodeNativeRequest(version uint16, r Request, features uint64, shard int8) (message.Message, error) {
	routed := RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 0x44}, Shard: shard}
	return encodeRoutedVersion(version, routed, features, wire.DefaultLimit)
}

func encodeRoutedVersion(version uint16, routed RoutedRequest, features uint64, limit uint32) (message.Message, error) {
	switch version {
	case 6:
		return EncodeRequest(routed.Request, features, limit)
	case 8:
		return EncodeRequestV8(routed, features, limit)
	case 9:
		return EncodeRequestV9(routed, features, limit)
	}
	return message.Message{}, fmt.Errorf("unsupported request version %d", version)
}

var unitRequestFeatures = map[uint16]uint64{6: oracleFeatures, 8: v8OracleFeatures, 9: v9UnitFeatures}

func requestEncoders() map[string]func(Request) (message.Message, error) {
	encoders := make(map[string]func(Request) (message.Message, error))
	for version, features := range unitRequestFeatures {
		encoders[fmt.Sprintf("v%d", version)] = func(r Request) (message.Message, error) {
			routed := RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 1}, Shard: -1}
			return encodeRoutedVersion(version, routed, features, wire.DefaultLimit)
		}
	}
	return encoders
}

func nativeAdmissionTarget(version uint16, m message.Message) (RequestAdmissionTarget, error) {
	switch version {
	case 8:
		return DecodeRequestV8AdmissionTarget(m, wire.DefaultLimit)
	case 9:
		return DecodeRequestV9AdmissionTarget(m, wire.DefaultLimit)
	}
	return RequestAdmissionTarget{}, fmt.Errorf("unsupported admission version %d", version)
}

func loadRequestProof[T any](t *testing.T, suite string) T {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", suite+"-native-provenance.json"))
	if err != nil {
		t.Fatal("read native request proof", err)
	}
	var proof T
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
	checkRequestSource(t, p.nativeRequestReceipt, producer)
}

func checkRequestSource(t *testing.T, p nativeRequestReceipt, producer string) {
	t.Helper()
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
	for path, module := range p.Submodules {
		commit, err := hex.DecodeString(module.Commit)
		archive, archiveErr := hex.DecodeString(module.Archive)
		if err != nil || archiveErr != nil || len(commit) != 20 || len(archive) != 32 {
			t.Fatal("missing pinned submodule evidence", path)
		}
	}

}

type nativeRequestReceipt struct {
	Commit       string            `json:"ceph_commit"`
	Image        string            `json:"image"`
	Architecture string            `json:"build_architecture"`
	Archive      string            `json:"source_archive_sha256"`
	Config       string            `json:"generated_config_sha256"`
	Cache        string            `json:"cmake_cache_sha256"`
	Binary       string            `json:"binary_sha256"`
	Library      string            `json:"native_library_sha256"`
	Compiler     string            `json:"compiler_binary_sha256"`
	Wrapper      string            `json:"wrapper_sha256"`
	Driver       string            `json:"build_driver_sha256"`
	Bootstrap    map[string]string `json:"bootstrap_sources_sha256"`
	Canonical    bool              `json:"canonical_message_encode_verified"`
	Decoder      bool              `json:"native_payload_decoder_verified"`
	Header       bool              `json:"native_message_header_verified"`
	BuildLog     string            `json:"build_log_sha256"`
	Execution    struct {
		Start           string `json:"start"`
		End             string `json:"end"`
		Name            string `json:"name"`
		Profile         string `json:"profile"`
		ExitCode        *int   `json:"exit_code"`
		ContainerExists *bool  `json:"container_exists_after_cleanup"`
	} `json:"execution"`
	Sources    map[string]string `json:"source_files_sha256"`
	Submodules map[string]struct {
		Commit  string `json:"commit"`
		Archive string `json:"archive_sha256"`
	} `json:"pinned_submodules"`
	SDK struct {
		Option     string `json:"cmake_option"`
		HaveJaeger bool   `json:"have_jaeger"`
	} `json:"sdk_tracing"`
}

type operationFixture struct {
	nativeRequestFixture
	Shape   string `json:"shape"`
	Decoded struct {
		Features   uint64 `json:"features"`
		Flags      uint64 `json:"flags"`
		MTime      uint32 `json:"mtime_seconds"`
		MTimeNanos uint32 `json:"mtime_nanoseconds"`
		Operations []struct {
			Code       uint16 `json:"code"`
			Flags      uint32 `json:"flags"`
			PayloadLen uint32 `json:"payload_len"`
			Union      string `json:"union_hex"`
			Input      string `json:"indata_hex"`
		} `json:"operations"`
	} `json:"decoded"`
}

type operationProof struct {
	nativeRequestReceipt
	Loader   string                      `json:"loader_audit"`
	Fixtures map[string]operationFixture `json:"fixtures"`
}

func nativeSegment(t *testing.T, encoded, hash string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != hash {
		t.Fatal("retained native segment hash differs")
	}
	return raw
}

func checkOSDBootstrap(t *testing.T, inputs map[string]string) {
	t.Helper()
	if len(inputs) != len(prototest.EncoderInputs) {
		t.Fatal("native SDK input set differs")
	}
	for _, name := range prototest.EncoderInputs {
		if inputs[name] != prototest.EncoderDigest(t, filepath.Join("..", "..", "..", "tools", name)) {
			t.Fatal("native SDK input differs", name)
		}
	}
}

// The retained requests use the same features at each version unless the
// suite explicitly includes the cache-pool bit.
var nativeRequestFeatures = map[uint16]uint64{
	6: 3026423347916342070, 8: 3386711319181820726, 9: 3387274269135242038,
}

func nativeFlagsOffset(version uint16) int {
	const (
		objectHashFlags = 8
		routedFlags     = 32
	)
	if version == 6 {
		return objectHashFlags
	}
	return routedFlags
}

const (
	extentLengthOffset  = 8
	checksumChunkOffset = extentLengthOffset + 8
	traceStart          = 63
	otelStart           = traceStart + 24
	otelEnd             = otelStart + 7
)

func checkNativeTrace(t *testing.T, front []byte, version uint16) {
	t.Helper()
	if version < 8 {
		return
	}
	if len(front) < otelEnd || !bytes.Equal(front[traceStart:otelStart], make([]byte, otelStart-traceStart)) ||
		version == 9 && !bytes.Equal(front[otelStart:otelEnd], []byte{1, 1, 1, 0, 0, 0, 0}) {
		t.Fatal("expected empty native trace")
	}
}

type nativeRequestFixture struct {
	Version    uint16 `json:"version"`
	Kind       string `json:"kind"`
	Ignore     bool   `json:"ignore_cache"`
	Header     string `json:"header_hex"`
	Front      string `json:"front_hex"`
	Middle     string `json:"middle_hex"`
	Data       string `json:"data_hex"`
	HeaderHash string `json:"header_sha256"`
	FrontHash  string `json:"front_sha256"`
	MiddleHash string `json:"middle_sha256"`
	DataHash   string `json:"data_sha256"`
	Decoded    struct {
		Features    uint64   `json:"features"`
		Flags       uint64   `json:"flags"`
		Pool        uint64   `json:"pool"`
		Seed        uint32   `json:"seed"`
		Shard       int8     `json:"shard"`
		RawHash     uint32   `json:"raw_hash"`
		ClientInc   uint32   `json:"client_inc"`
		ReqInc      uint32   `json:"reqid_inc"`
		ReqTID      uint64   `json:"reqid_tid"`
		Epoch       uint32   `json:"epoch"`
		LocatorHash int64    `json:"locator_hash"`
		Object      string   `json:"object"`
		Key         string   `json:"key"`
		Namespace   string   `json:"namespace"`
		Snap        uint64   `json:"snap"`
		SnapSeq     uint64   `json:"snap_seq"`
		Snaps       []uint64 `json:"snaps"`
		Retry       int32    `json:"retry_attempt"`
		Seconds     uint32   `json:"mtime_seconds"`
		Nanoseconds uint32   `json:"mtime_nanoseconds"`
		OTELValid   bool     `json:"otel_valid"`
		Final       bool     `json:"finish_decode_performed"`
		Second      bool     `json:"second_finish_decode_needed"`
		Operation   struct {
			Code       uint16 `json:"code"`
			Flags      uint32 `json:"flags"`
			Offset     uint64 `json:"offset"`
			Length     uint64 `json:"length"`
			PayloadLen uint32 `json:"payload_len"`
			Union      string `json:"union_hex"`
			Data       string `json:"indata_hex"`
		} `json:"operation"`
	} `json:"decoded"`
}

func (f nativeRequestFixture) segments(t *testing.T) (header, front, middle, data []byte) {
	t.Helper()
	return nativeSegment(t, f.Header, f.HeaderHash), nativeSegment(t, f.Front, f.FrontHash),
		nativeSegment(t, f.Middle, f.MiddleHash), nativeSegment(t, f.Data, f.DataHash)
}
