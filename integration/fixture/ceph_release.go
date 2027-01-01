package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// cephReleasesJSON is a byte-identical copy of tools/ceph_releases.json: for
// every supported release, the patch that the native encoders and the C++
// clients are built from. This module cannot embed a file of another module;
// TestCephReleasesAreTheDeclaredOnes compares the two.
//
//go:embed ceph_releases.json
var cephReleasesJSON []byte

// Additional daemon images for CI leave the encoder inputs unchanged.
//
//go:embed ci_patches.json
var ciPatchesJSON []byte

// cephRelease is one Ceph patch release.
type cephRelease struct {
	Family  string `json:"family"`
	Number  uint8  `json:"number"`
	Version string `json:"version"`
	Commit  string `json:"commit"`
	Image   string `json:"image"`
}

type cephReleaseSet struct {
	Reference string                 `json:"reference"`
	Releases  map[string]cephRelease `json:"releases"`
	CI        map[string]cephRelease `json:"ci"`
	Probes    map[string]cephRelease `json:"probes"`
}

var cephReleases = mustCephReleases(cephReleasesJSON, ciPatchesJSON)

func mustCephReleases(documents ...[]byte) cephReleaseSet {
	var set cephReleaseSet
	for _, data := range documents {
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&set); err != nil {
			panic(err)
		}
	}
	for name, release := range set.Releases {
		release.Family = name
		set.Releases[name] = release
	}
	if _, ok := set.Releases[set.Reference]; !ok {
		panic("no reference Ceph release " + set.Reference)
	}
	return set
}

func (s cephReleaseSet) reference() cephRelease { return s.Releases[s.Reference] }

// cephEnv selects the patch release of the daemons, such as 19.2.8. Empty is
// the reference release. CEPH_MSGR_TEST_IMAGE replaces only its image.
const cephEnv = "CEPH_MSGR_TEST_CEPH"

var cephVersion = regexp.MustCompile(`^(\d+)\.2\.\d+$`)

// selectRelease is the release of a version. The commit of a patch that
// ceph_releases.json does not name is known once its image is here
// (readRelease).
func (s cephReleaseSet) selectRelease(version string) (cephRelease, error) {
	if version == "" {
		return s.reference(), nil
	}
	if match := cephVersion.FindStringSubmatch(version); match != nil {
		for _, release := range s.Releases {
			if match[1] != strconv.Itoa(int(release.Number)) {
				continue
			}
			for _, pins := range []map[string]cephRelease{s.CI, s.Probes} {
				if pin, ok := pins[release.Family]; ok && pin.Version == version {
					pin.Family = release.Family
					return pin, nil
				}
			}
			if release.Version != version {
				release.Version, release.Commit, release.Image = version, "", "quay.io/ceph/ceph:v"+version
			}
			return release, nil
		}
	}
	return cephRelease{}, fmt.Errorf("%s=%s is not a patch of a supported Ceph release", cephEnv, version)
}

// release is the release that this fixture's daemons run.
func (p profile) release() cephRelease {
	if p.ceph.Number == 0 {
		return cephReleases.reference()
	}
	return p.ceph
}

// keyTypes are the CephX key types that the release has, the fixture's default
// first. Quincy and Reef have no AES256K handler (src/auth/Crypto.cc of v17.2.8,
// v18.2.7 and v18.2.8).
func (r cephRelease) keyTypes() []string {
	if r.Number < 19 {
		return []string{"aes"}
	}
	return []string{"aes256k", "aes"}
}

func (r cephRelease) daemonVersion() string {
	return fmt.Sprintf("ceph version %s (%s)", r.Version, r.Commit)
}

var daemonVersionLine = regexp.MustCompile(`^ceph version (\d+\.2\.\d+\S*) \(([0-9a-f]{40})\) (\w+) \(\w+(?: - \w+)?\)$`)

// readRelease completes the release of a profile from its image, unless the
// image is one that ceph_releases.json names by digest.
func readRelease(ctx context.Context, p profile) (cephRelease, error) {
	release := p.release()
	if release.Commit != "" && p.image == release.Image {
		return release, nil
	}
	line, err := imageVersion(ctx, p.image)
	if err != nil {
		return cephRelease{}, fmt.Errorf("read the Ceph version of %s: %w", p.image, err)
	}
	return release.named(line, p.image)
}

// named is the release with the version and commit that its image reports. A
// local build of the same release may report another patch.
func (r cephRelease) named(line, image string) (cephRelease, error) {
	match := daemonVersionLine.FindStringSubmatch(strings.TrimSpace(line))
	if match == nil || match[3] != r.Family || !strings.HasPrefix(match[1], strconv.Itoa(int(r.Number))+".") {
		return cephRelease{}, fmt.Errorf("image %s is %q, not Ceph %s", image, strings.TrimSpace(line), r.Version)
	}
	if image == "quay.io/ceph/ceph:v"+r.Version && match[1] != r.Version {
		return cephRelease{}, fmt.Errorf("image %s reports version %s", image, match[1])
	}
	r.Version, r.Commit, r.Image = match[1], match[2], image
	return r, nil
}

func imageVersion(ctx context.Context, image string) (_ string, err error) {
	container, err := testcontainers.Run(ctx, image, testcontainers.WithEntrypoint("ceph", "--version"),
		testcontainers.WithWaitStrategy(wait.ForExit().WithExitTimeout(time.Minute)))
	defer func() { err = errors.Join(err, testcontainers.TerminateContainer(container)) }()
	if err != nil {
		return "", err
	}
	logs, err := container.Logs(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = logs.Close() }()
	output, err := io.ReadAll(io.LimitReader(logs, 4096))
	return string(output), err
}
