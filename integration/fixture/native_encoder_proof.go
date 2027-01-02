package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
)

// Bind each MDS header and segment validator to its exact producer and vectors.
var mdsProofs = map[encoderKind]struct {
	label    string
	spec     nativeEncoderSpec
	validate func(string, map[string]any, map[string][]byte) error
}{
	encodeMdsMaps:      {"map", mdsMapEncoderSpec, validateNativeMDSMapFixture},
	encodeMdsSessions:  {"session", mdsSessionEncoderSpec, validateNativeMDSSessionFixture},
	encodeMdsRequests:  {"request", mdsRequestEncoderSpec, validateNativeMDSRequestFixture},
	encodeMdsCaps:      {"capability", mdsCapsEncoderSpec, validateNativeMDSCapsFixture},
	encodeMdsReconnect: {"reconnect", mdsReconnectEncoderSpec, validateNativeMDSReconnectFixture},
}

func readNativeEncoderProof(path, wrapperHash string) (map[string]any, error) {
	return readNativeEncoderProofFor(path, wrapperHash, mutationEncoderSpec)
}

func readNativeEncoderProofFor(path, wrapperHash string, spec nativeEncoderSpec) (map[string]any, error) {
	// Offline tests replay the original Tentacle receipts. Live encodes
	// select their release from the fixture definition instead.
	retained := cephRelease{
		Family: "tentacle", Number: 20, Version: "20.2.4",
		Commit: "7f793731f1b39eb4f465e960113d2363c311b964",
		Image:  "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9",
	}
	return readReleaseProof(path, wrapperHash, spec, retained, false)
}

func readReleaseProof(path, wrapperHash string, spec nativeEncoderSpec, pin cephRelease, live bool) (map[string]any, error) {
	mds, ok := mdsProofs[spec.kind]
	if spec.kind != osdEncoder {
		if !ok {
			return nil, errors.New("unknown native encoder kind")
		}
		want := mds.spec
		if spec.command != want.command || spec.wrapper != want.wrapper || spec.driver != want.driver ||
			!slices.Equal(spec.names, want.names) || spec.requests != 0 || spec.events != 0 || spec.controls ||
			spec.requestVersion != 0 || spec.mixedV8 || spec.replyVersion != 0 {
			return nil, fmt.Errorf("unsupported native MDS %s encoder specification", mds.label)
		}
	}

	proof, err := scanReleaseProof(path)
	if err != nil {
		return nil, fmt.Errorf("scan native proof: %w", err)
	}
	if err := verifyReleaseHeader(proof, wrapperHash, spec, pin, live); err != nil {
		return nil, fmt.Errorf("verify native proof header: %w", err)
	}
	fixtures, ok := proof["fixtures"].(map[string]any)
	if !ok || len(fixtures) != len(spec.names) {
		return nil, fmt.Errorf("native proof lacks its %d encoder vectors", len(spec.names))
	}
	for i, name := range spec.names {
		fixture, ok := fixtures[name].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("native proof lacks %s", name)
		}

		segments, err := decodeProofSegments(name, fixture, spec)
		if err != nil {
			return nil, fmt.Errorf("decode vector %s: %w", name, err)
		}
		if spec.kind != osdEncoder {
			err = verifyMDSVector(name, fixture, segments, spec, pin)
		} else {
			err = verifyOSDVector(name, fixture, segments, spec, i)
		}
		if err != nil {
			return nil, fmt.Errorf("verify vector %s: %w", name, err)
		}
	}
	return proof, nil
}

func scanReleaseProof(path string) (map[string]any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64<<10), 2<<20)
	var proof map[string]any
	for scanner.Scan() {
		var candidate map[string]any
		decoder := json.NewDecoder(bytes.NewReader(scanner.Bytes()))
		decoder.UseNumber()
		if decoder.Decode(&candidate) == nil && candidate["ceph_commit"] != nil {
			proof = candidate
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return proof, nil
}

func verifyReleaseHeader(proof map[string]any, wrapperHash string, spec nativeEncoderSpec, pin cephRelease, live bool) error {
	if (live || proof["ceph_release"] != nil) && proof["ceph_release"] != pin.Family {
		return errors.New("native proof release differs from the selected family")
	}
	if proof["ceph_commit"] != pin.Commit || proof["image"] != pin.Image || proof["native_payload_encoder_verified"] != true || proof["native_message_header_verified"] != true || proof["wrapper_sha256"] != wrapperHash {
		return errors.New("native proof lacks the exact source, image, wrapper or successful payload/header encoding receipt")
	}
	if spec.command != mutationEncoderSpec.command && proof["native_payload_decoder_verified"] != true {
		return errors.New("native proof lacks its independent decoder receipt")
	}
	if spec.kind != osdEncoder {
		if err := validateNativeMDSMapSourceProof(proof, pin); err != nil {
			return err
		}
	}

	return nil
}

func decodeProofSegments(name string, fixture map[string]any, spec nativeEncoderSpec) (map[string][]byte, error) {
	// Only the capability suite carries a (possibly empty) middle segment,
	// and only the reconnect suite an empty front (its payload is data).
	names := []string{"header", "front", "data"}
	if spec.kind == encodeMdsCaps {
		names = []string{"header", "front", "middle", "data"}
	}
	segments := make(map[string][]byte, len(names))
	for _, segment := range names {
		h, ok := fixture[segment+"_hex"].(string)
		data, err := hex.DecodeString(h)
		number, numeric := fixture[segment+"_bytes"].(json.Number)
		count, countErr := number.Int64()
		if !ok || err != nil || !numeric || countErr != nil || count != int64(len(data)) || segment == "front" && (len(data) == 0) != (spec.kind == encodeMdsReconnect) || segment == "header" && len(data) != 41 {
			return nil, fmt.Errorf("native proof has invalid %s %s bytes", name, segment)
		}
		segments[segment] = data
	}

	return segments, nil
}

func verifyMDSVector(name string, fixture map[string]any, segments map[string][]byte, spec nativeEncoderSpec, pin cephRelease) error {
	validate := mdsProofs[spec.kind].validate
	if version := map[string]uint8{"quincy": 11, "umbrella": 13}[pin.Family]; spec.kind == encodeMdsCaps && version != 0 {
		validate = func(name string, f map[string]any, s map[string][]byte) error {
			return validateCapsVersion(name, f, s, version)
		}
	}
	if spec.kind == encodeMdsSessions && pin.Family == "quincy" {
		validate = func(name string, f map[string]any, s map[string][]byte) error {
			return validateSessionVersion(name, f, s, 5)
		}
	}
	if spec.kind == encodeMdsRequests && pin.Family != "tentacle" {
		version := map[string]uint8{"quincy": 6, "reef": 7, "umbrella": 9}[pin.Family]
		validate = func(name string, f map[string]any, s map[string][]byte) error {
			return validateRequestVersion(name, f, s, version)
		}
	}

	return validate(name, fixture, segments)
}

func verifyOSDVector(name string, fixture map[string]any, segments map[string][]byte, spec nativeEncoderSpec, i int) error {
	requestVersion := spec.requestVersion
	if spec.replyVersion != 0 && (spec.replyVersion != 8 || spec.requests != 0 || spec.events != 0 || spec.controls || spec.requestVersion != 0 || spec.mixedV8) {
		return errors.New("native proof has unsupported all-reply v8 configuration")
	}
	if spec.mixedV8 && (requestVersion != 8 || spec.requests < 1 || spec.requests >= len(spec.names)) {
		return errors.New("native proof has unsupported mixed v8-request/v6-reply configuration")
	}
	if requestVersion != 0 && (requestVersion != 8 || !spec.mixedV8 && spec.requests != len(spec.names) || spec.events != 0 || spec.controls) {
		return errors.New("native proof has unsupported request-version suite configuration")
	}
	request := spec.replyVersion == 0 && (i == 0 || i < spec.requests)
	if err := validateNativeEncoderHeaderVersions(name, fixture, segments, request, spec.events > 0 && i >= len(spec.names)-spec.events, spec.controls, requestVersion, spec.replyVersion); err != nil {
		return err
	}
	if spec.controls {
		if err := validateNativeBackoffDecoder(name, fixture, segments["front"]); err != nil {
			return err
		}
	}
	if requestVersion == 8 && (i == 0 || i < spec.requests) {
		if err := validateNativeRequestV8Decoder(name, fixture, segments["front"]); err != nil {
			return err
		}
	}
	if spec.replyVersion == 8 {
		if err := validateNativeReplyV8Decoder(name, fixture, segments["data"]); err != nil {
			return err
		}
	}
	return nil
}

func validateNativeMDSMapSourceProof(proof map[string]any, pin cephRelease) error {
	if proof["canonical_message_encode_verified"] != true {
		return errors.New("native MDS proof lacks fresh canonical Message::encode verification")
	}
	archives := map[string]string{
		"93037348b1a1afd7601232d52dd4748e7f9c75f5": "5f36ed7acb165a0bbc73d13df9c1a2e16aeffb574a1bfe6b8bd0e6a12ec6d297",
		"7f793731f1b39eb4f465e960113d2363c311b964": "f2144fc4375532342657dc531e256f04aab51ad35e46beec6d6b940eeccbbc1d",
		"8d786039e2c281d4fabce0ca5097a5873a169fc7": "c368a3d408167f3112b22046956efd610154d9127c035ed45e67b3039f6f9bc9",
		"6b0e988052ec84cf2d4a54ff9bbbc5e720b621ad": "c647018a87505f73d439892bb2e1e0e4929c4380d8d75412198d2fdeeaa03ed6",
		"f817ceb7f187defb1d021d6328fa833eb8e943b3": "3333f65ef192580c295d5d5a66c973aefec7a8334b0174142e7c17b78726a86a",
	}
	if archives[pin.Commit] == "" || proof["source_archive_url"] != "https://codeload.github.com/ceph/ceph/tar.gz/"+pin.Commit || proof["source_archive_sha256"] != archives[pin.Commit] {
		return errors.New("native MDS proof differs from the pinned source archive")
	}
	for _, field := range []string{"wrapper_sha256", "generated_config_sha256", "native_library_sha256", "binary_sha256", "build_driver_sha256"} {
		text, ok := proof[field].(string)
		digest, err := hex.DecodeString(text)
		if !ok || err != nil || len(digest) != sha256.Size || text != strings.ToLower(text) {
			return fmt.Errorf("native MDS proof lacks its %s provenance digest", field)
		}
	}
	if proof["launcher_sha256"] != proof["build_driver_sha256"] {
		return errors.New("native MDS launcher differs from its build driver")
	}
	loader, ok := proof["loader_audit"].(string)
	if !ok || strings.Contains(loader, "not found") || !strings.Contains(loader, "libceph-common.so.2 => /native-cache/work/build/lib/libceph-common.so.2") {
		return errors.New("native MDS proof does not load its matching pinned ceph-common")
	}
	return nil
}
