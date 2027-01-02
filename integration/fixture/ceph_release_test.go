package main

import (
	"bytes"
	"os"
	"testing"
)

func TestCephReleasesAreTheDeclaredOnes(t *testing.T) {
	declared, err := os.ReadFile("../../tools/ceph_releases.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(declared, cephReleasesJSON) {
		t.Fatal("copy tools/ceph_releases.json to integration/fixture/ceph_releases.json")
	}
}

func TestReleaseSelection(t *testing.T) {
	quincy, umbrella := cephReleases.Releases["quincy"], cephReleases.Releases["umbrella"]
	for version, want := range map[string]cephRelease{
		"":               cephReleases.reference(),
		umbrella.Version: umbrella,
		quincy.Version:   quincy,
		"18.2.0":         {Family: "reef", Number: 18, Version: "18.2.0", Image: "quay.io/ceph/ceph:v18.2.0"},
	} {
		p, err := loadProfile(func(name string) string { return map[string]string{cephEnv: version}[name] })
		if err != nil || p.release() != want || p.image != want.Image {
			t.Errorf("%q selects %+v, %v", version, p.release(), err)
		}
	}
	for _, version := range []string{"16.2.15", "20.3.0", "20.2", "v20.2.6", "tentacle", "20.2.6-1"} {
		if _, err := loadProfile(func(name string) string { return map[string]string{cephEnv: version}[name] }); err == nil {
			t.Errorf("%q is admitted", version)
		}
	}
}

func TestDaemonPinsKeepTheEncoderReleases(t *testing.T) {
	for _, pins := range []map[string]cephRelease{cephReleases.CI, cephReleases.Probes} {
		for family, pin := range pins {
			pin.Family = family
			got, err := cephReleases.selectRelease(pin.Version)
			if err != nil || got != pin || got.Commit == "" || got.Number != cephReleases.Releases[family].Number {
				t.Errorf("%s selects %+v, %v", pin.Version, got, err)
			}
		}
	}
}

func TestReleaseIsReadFromItsImage(t *testing.T) {
	const commit = "0123456789012345678901234567890123456789"
	asked, err := cephReleases.selectRelease("18.2.0")
	if err != nil {
		t.Fatal(err)
	}
	got, err := asked.named("ceph version 18.2.0 ("+commit+") reef (stable)\n", asked.Image)
	if err != nil || got.Commit != commit || got.daemonVersion() != "ceph version 18.2.0 ("+commit+")" {
		t.Fatal(got, err)
	}
	local, err := asked.named("ceph version 18.2.9-3-gabc ("+commit+") reef (dev)", "localhost/ceph:mine")
	if err != nil || local.Version != "18.2.9-3-gabc" || local.Image != "localhost/ceph:mine" {
		t.Fatal(local, err)
	}
	// Some patches also name the build type.
	tentacle, err := cephReleases.selectRelease("20.2.4")
	if err != nil {
		t.Fatal(err)
	}
	built, err := tentacle.named("ceph version 20.2.4 ("+commit+") tentacle (stable - RelWithDebInfo)\n", tentacle.Image)
	if err != nil || built.Commit != commit {
		t.Fatal(built, err)
	}
	for _, line := range []string{"", "ceph version 18.2.1 (" + commit + ") reef (stable)", "ceph version 19.2.0 (" + commit + ") squid (stable)", "ceph version 18.2.0 (none) reef (stable)"} {
		if _, err := asked.named(line, asked.Image); err == nil {
			t.Errorf("%q is admitted for %s", line, asked.Image)
		}
	}
}
