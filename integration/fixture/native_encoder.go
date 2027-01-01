package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/testcontainers/testcontainers-go"
)

var nativeEncoderCommit = cephReleases.reference().Commit

// runNativeEncoder regenerates a native vector suite for the requested release.
//
//	go -C integration/fixture run . <spec.command> -ceph <family> -cache .artifacts/native-sdk -output <proof.json>
//
// It copies the tools/ wrappers and spec.driver into a disposable container of
// the selected image, where the driver builds the pinned Ceph source with its
// official CMake configuration, links only the selected wrapper and prints the
// proof. Each fixture's front_hex, data_hex and header_hex become the
// <name>.{front,data,header}.hex files in the consuming package's testdata and
// the proof becomes the suite's *-native-provenance.json. Other releases use
// a subdirectory named for the family. Serialize builds sharing a cache.
func runNativeEncoder(ctx context.Context, args []string, spec nativeEncoderSpec) (result error) {
	flags := flag.NewFlagSet(spec.command, flag.ContinueOnError)
	family := flags.String("ceph", cephReleases.Reference, "Ceph release family")
	project := flags.String("project", "../..", "product checkout")
	cache := flags.String("cache", "", "optional persistent native build cache")
	output := flags.String("output", "", "required native proof JSON output")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *output == "" {
		return fmt.Errorf("%s requires -output PATH and no positional arguments", spec.command)
	}
	pin, ok := cephReleases.Releases[*family]
	if !ok {
		return fmt.Errorf("unsupported encoder release %q", *family)
	}
	if *family != cephReleases.Reference {
		if err := checkEncoderRelease(*project, spec, *family); err != nil {
			return err
		}
	}
	if *cache != "" {
		*cache = filepath.Join(*cache, pin.Commit)
	}
	root, err := filepath.Abs(*project)
	if err != nil {
		return err
	}
	wrapper := filepath.Join(root, "tools", spec.wrapper)
	input, err := os.ReadFile(wrapper)
	if err != nil {
		return err
	}
	wrapperHash := fmt.Sprintf("%x", sha256.Sum256(input))
	if *cache == "" {
		*cache, err = os.MkdirTemp("", "ceph-native-encoder-")
		if err != nil {
			return err
		}
		defer func() {
			var cleanup *cleanupFailure
			if !errors.As(result, &cleanup) {
				_ = os.RemoveAll(*cache)
			}
		}()
	} else if err := os.MkdirAll(*cache, 0700); err != nil {
		return err
	}
	*cache, err = filepath.Abs(*cache)
	if err != nil {
		return err
	}
	log, err := os.OpenFile(*output+".log", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = log.Close() }()
	fmt.Println("Native encoder cache:", *cache)
	build, stop := context.WithTimeout(ctx, 28*time.Minute)
	defer stop()
	target, err := testcontainers.GenericContainer(build, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: pin.Image, Env: map[string]string{"CEPH_MSGR_NATIVE_CEPH": pin.Family}, Entrypoint: []string{"/usr/bin/sleep"}, Cmd: []string{"infinity"},
			Labels: map[string]string{"ceph-msgr-go.native-encoder": "true"},
			HostConfigModifier: func(host *container.HostConfig) {
				host.Mounts = append(host.Mounts, mount.Mount{Type: mount.TypeBind, Source: *cache, Target: "/native-cache"})
			},
		}, Started: true,
	})
	terminated := false
	terminate := func() error {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if target != nil && !terminated {
			if err := target.Terminate(cleanup); err != nil {
				return &cleanupFailure{cause: err}
			}
			terminated = true
		}
		return nil
	}
	defer func() { result = errors.Join(result, terminate()) }()
	if err != nil {
		return err
	}
	// A shared SDK cache can retain every oracle target. Supply all original
	// wrapper sources during configuration, then build only the selected target.
	files := append([]string{spec.driver, allocHintEncoderSpec.driver, "ceph_releases.json", "native_vector.h", "native_bytes.h"}, encoderInputs[:]...)
	for _, suite := range nativeEncoders {
		files = append(files, suite.wrapper)
	}
	if spec.command == writeSameEncoderSpec.command {
		files = append(files, "build_sparse_read_oracle.py", "osd_writesame_oracle.cc")
	}
	if spec.command == u64XattrEncoderSpec.command {
		files = append(files, "build_sparse_read_oracle.py", "osd_u64_xattr_oracle.cc")
	}
	if spec.command == sparseReadEncoderSpec.command {
		files = append(files, "build_sparse_read_oracle.py", "osd_sparse_read_oracle.cc")
	}
	for _, name := range files {
		if err := target.CopyFileToContainer(build, filepath.Join(root, "tools", name), "/tmp/"+name, 0600); err != nil {
			return err
		}
	}
	code, err := mountedExec(build, target, *cache, "/native-cache", []string{"python3", "-u", "/tmp/" + spec.driver, "--build-native", "--work", "/native-cache/work", "--wrapper", "/tmp/" + spec.wrapper}, log, 2<<20)
	if err != nil || code != 0 {
		return fmt.Errorf("native encoder exit=%d, build log %s: %w", code, *output+".log", errors.Join(err, errors.New("native encoding failed")))
	}
	if err := log.Close(); err != nil {
		return err
	}
	proof, err := readReleaseProof(*output+".log", wrapperHash, spec, pin, true)
	if err != nil {
		return err
	}
	if err := verifyEncoderInputs(filepath.Join(root, "tools"), input, proof); err != nil {
		return err
	}
	if spec.kind != osdEncoder {
		driver, err := os.ReadFile(filepath.Join(root, "tools", spec.driver))
		if err != nil {
			return err
		}
		if proof["build_driver_sha256"] != fmt.Sprintf("%x", sha256.Sum256(driver)) {
			return errors.New("native MDS proof differs from its compiled driver")
		}
	}
	proof["builder_container_id"] = target.GetContainerID()
	if err := terminate(); err != nil {
		return err
	}
	proof["builder_termination_completed"] = true
	data, err := json.MarshalIndent(proof, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(*output, append(data, '\n'), 0600); err != nil {
		return err
	}
	fmt.Println("Native front/data/header proof:", *output)
	return nil
}

// Non-reference builds follow the same declarations as native_vectors.py.
// A comparison can share the original files when all segments match.
func checkEncoderRelease(root string, spec nativeEncoderSpec, family string) error {
	area := "osd"
	if spec.kind != osdEncoder {
		area = "mds"
	}
	dir := filepath.Join(root, "internal", "proto", area, "testdata")
	for _, sub := range []string{family, ""} {
		paths, err := filepath.Glob(filepath.Join(dir, sub, "*.json"))
		if err != nil {
			return err
		}
		for _, path := range paths {
			var receipt struct {
				Suite       string
				Producer    string
				Comparisons map[string]json.RawMessage
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if err := json.Unmarshal(data, &receipt); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			if receipt.Suite == strings.TrimSuffix(spec.driver, "_native_encoder.py") &&
				(receipt.Producer == family || receipt.Comparisons[family] != nil) {
				return nil
			}
		}
	}
	return fmt.Errorf("%s has no declared vectors for %s", spec.command, family)
}

var encoderInputs = [...]string{"native_builder.py", "native_env.py", "native_features.h", "native_features.py"}

func verifyEncoderInputs(dir string, wrapper []byte, proof map[string]any) error {
	inputs, ok := proof["bootstrap_sources_sha256"].(map[string]any)
	if !ok || len(inputs) != len(encoderInputs) {
		return errors.New("native SDK input set differs")
	}
	for _, name := range encoderInputs {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if inputs[name] != fmt.Sprintf("%x", sha256.Sum256(data)) {
			return fmt.Errorf("native SDK input differs: %s", name)
		}
	}
	vector := strings.Contains(string(wrapper), "#include \"native_vector.h\"")
	for field, name := range map[string]string{
		"vector_header_sha256": "native_vector.h",
		"bytes_header_sha256":  "native_bytes.h",
	} {
		if !vector && !strings.Contains(string(wrapper), "#include \""+name+"\"") {
			if _, ok := proof[field]; ok {
				return fmt.Errorf("unexpected native header: %s", name)
			}
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if proof[field] != fmt.Sprintf("%x", sha256.Sum256(data)) {
			return fmt.Errorf("native header differs: %s", name)
		}
	}
	return nil
}
