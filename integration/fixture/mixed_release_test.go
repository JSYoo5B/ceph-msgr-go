package main

import (
	"encoding/json"
	"testing"
)

func TestMixedSiteRequiresCheckpoint(t *testing.T) {
	for _, in := range []*fixtureInput{destinationCeph, rgwCeph} {
		if _, err := loadEnvironmentProfile([]string{cephEnv + "=20.2.6", in.variable + "=19.2.8"}); err == nil {
			t.Errorf("accepted %s outside its checkpoint", in.name)
		}
	}
}

func TestMixedReleaseAdmission(t *testing.T) {
	for _, v := range []string{"21.2.2", "18.2.0", "17.2.8", "invalid"} {
		if _, err := loadEnvironmentProfile([]string{cephEnv + "=20.2.6", osdCeph.variable + "=" + v}); err == nil {
			t.Errorf("accepted OSD %s", v)
		}
	}
	p, err := loadEnvironmentProfile([]string{cephEnv + "=19.2.8", peersCeph.variable + "=17.2.8", oracleCeph.variable + "=18.2.7"})
	if err != nil || p.roleRelease(mgrCeph).Number != 17 || p.roleRelease(oracleCeph).Number != 18 || p.keyType != "aes" || p.serviceCipher != "aes" {
		t.Fatalf("mixed release selection: %v", err)
	}
}

func TestDaemonVersionRequiresBothPatchAndFamily(t *testing.T) {
	want := cephReleases.reference()
	data, err := json.Marshal(map[string]string{"version": want.Version, "release": want.Family})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := checkSocketVersion("osd.0", data, want); err != nil || got != want.Version {
		t.Fatal(got, err)
	}
	for _, wrong := range []string{"", "{}", `{"version":"20.2.0","release":"tentacle"}`, `{"version":"20.2.6","release":"squid"}`, string(data) + "!"} {
		if _, err := checkSocketVersion("osd.0", []byte(wrong), want); err == nil {
			t.Fatalf("accepted invalid version %q", wrong)
		}
	}
}
