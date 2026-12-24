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

func TestReleaseFamilyAdmission(t *testing.T) {
	umbrella := cephReleases.Releases["umbrella"].Image
	for name, test := range map[string]struct {
		env    map[string]string
		family string
	}{
		"default":                   {nil, "tentacle"},
		"umbrella":                  {map[string]string{"CEPH_MSGR_TEST_CEPH": "umbrella", "CEPH_MSGR_TEST_IMAGE": umbrella}, "umbrella"},
		"another Tentacle patch":    {map[string]string{"CEPH_MSGR_TEST_IMAGE": "quay.io/ceph/ceph:v20.2.3"}, "tentacle"},
		"family on reference image": {map[string]string{"CEPH_MSGR_TEST_CEPH": "umbrella"}, ""},
		"family image, no family":   {map[string]string{"CEPH_MSGR_TEST_IMAGE": umbrella}, ""},
		"reference by name":         {map[string]string{"CEPH_MSGR_TEST_CEPH": "tentacle"}, ""},
		"unknown family":            {map[string]string{"CEPH_MSGR_TEST_CEPH": "quincy"}, ""},
	} {
		p, err := loadProfile(func(key string) string { return test.env[key] })
		if (err == nil) != (test.family != "") || err == nil && p.release().Family != test.family {
			t.Errorf("%s: error %v", name, err)
		}
	}
}
