package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
)

// cephReleasesJSON is a byte-identical copy of tools/ceph_releases.json, the
// definition of every release family's pin. This module cannot embed a file
// of another module; TestCephReleasesAreTheDeclaredOnes compares the two.
//
//go:embed ceph_releases.json
var cephReleasesJSON []byte

// cephRelease is one release family's pinned patch.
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
}

var cephReleases = mustCephReleases(cephReleasesJSON)

func mustCephReleases(data []byte) cephReleaseSet {
	var set cephReleaseSet
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&set); err != nil {
		panic(err)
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

// cephInput selects another release family than the reference. Empty is the
// reference family.
var cephInput = defineInput("ceph", "")

// release is the pin this fixture's daemons are compared with.
func (p profile) release() cephRelease {
	if name := p.input(cephInput); name != "" {
		return cephReleases.Releases[name]
	}
	return cephReleases.reference()
}

// releaseProblem refuses an undeclared family and a family on another image.
func releaseProblem(p profile) error {
	name := p.input(cephInput)
	if name == "" {
		for family, release := range cephReleases.Releases {
			if family != cephReleases.Reference && p.image == release.Image {
				return fmt.Errorf("the %s image needs %s=%s", family, cephInput.variable, family)
			}
		}
		return nil
	}
	release, ok := cephReleases.Releases[name]
	if !ok || name == cephReleases.Reference {
		return fmt.Errorf("%s=%s is not a declared release family beside the reference", cephInput.variable, name)
	}
	if p.image != release.Image {
		return fmt.Errorf("%s=%s requires image %s, not %s", cephInput.variable, name, release.Image, p.image)
	}
	return nil
}

func (r cephRelease) daemonVersion() string {
	return fmt.Sprintf("ceph version %s (%s)", r.Version, r.Commit)
}
