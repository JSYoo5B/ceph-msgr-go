package main

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

// pinnedProfileFields is the frozen field set of profile. No new input becomes
// a field: an input is declared with defineInput beside the code that reads
// it, so this literal never gains a name.
var pinnedProfileFields = []string{
	"ceph",
	"monAddresses", "fsid", "peers", "mdsFreshIdentity", "mdsCommandsIdentity", "mdsSessionsForeignIdentity",
	"mdsCephFSIdentity", "mdsCephFSRecoveryIdentity", "mdsCephFSRanksIdentity", "mdsCephFSCompletionIdentity",
	"mdsCephFSCompletion", "mdsCephFSDataIdentity", "mdsCephFSData", "mdsFresh", "mdsCommands", "mdsSessions",
	"mdsCephFS", "mdsCephFSRanks", "mdsCephFSRanksReplay", "rbdBase", "rbdBaseIdentity", "image", "keyType",
	"serviceCipher", "ipFamily", "mgrCount", "runtime", "race", "expireTickets", "idleSessions", "authEpoch",
	"shortTickets", "authEpochCycles", "sparseReadOracle", "mapExtOracle", "u64XattrOracle", "writeSameOracle",
	"osdProfile", "nativeMgrPreparation", "monPing", "osdCachePools", "mgrService", "modeRejection",
	"connectionMode", "mappedIPv6", "osd", "osdStore", "osdReplicas", "stressDuration", "testRun", "testTimeout",
	"diagnostics", "capabilities", "defaultRun", "osdSoak", "sourceSHA", "rgwNative", "monFreeze",
	"inputs",
}

// withInput declares a fixture input for the duration of one test.
func withInput(t *testing.T, name, fallback string) *fixtureInput {
	t.Helper()
	in := defineInput(name, fallback)
	t.Cleanup(func() { delete(fixtureInputs, in.variable) })
	return in
}

func panics(f func()) (recovered any) {
	defer func() { recovered = recover() }()
	f()
	return nil
}

// The profile's fields are frozen, and a declaration may not name the
// variable of one of them.
func TestProfileFieldsArePinned(t *testing.T) {
	ty := reflect.TypeOf(profile{})
	var fields []string
	for i := range ty.NumField() {
		fields = append(fields, ty.Field(i).Name)
	}
	if !slices.Equal(fields, pinnedProfileFields) {
		t.Fatalf("profile fields %v, pinned %v: declare a new input with defineInput", fields, pinnedProfileFields)
	}
	pinned := pinnedInputVariables()
	for _, variable := range []string{"CEPH_MSGR_TEST_KEY_TYPE", "CEPH_MSGR_TEST_RUN", "CEPH_MSGR_TEST_TIMEOUT", cephEnv, rgwNativeEnv} {
		if !slices.Contains(pinned, variable) {
			t.Errorf("pinned variables %v lack %s", pinned, variable)
		}
	}
	for _, name := range []string{"key_type", "run", "osd", "ceph", "rgw_native", "diagnostics"} {
		if recovered := panics(func() { defineInput(name, "") }); recovered == nil {
			delete(fixtureInputs, profileInputPrefix+strings.ToUpper(name))
			t.Errorf("an input of the pinned variable of %s was declared", name)
		}
	}
}

// A declaration is admitted once; a second declaration of one name and an
// invalid name are refused.
func TestDuplicateAndInvalidInputDeclarationsAreRefused(t *testing.T) {
	withInput(t, "declared_probe", "0")
	if recovered := panics(func() { defineInput("declared_probe", "1") }); recovered == nil ||
		!strings.Contains(recovered.(string), "duplicate fixture input declared_probe") {
		t.Fatal("a duplicate declaration was admitted:", recovered)
	}
	for _, name := range []string{"", "Upper", "1st", "with-dash"} {
		if recovered := panics(func() { defineInput(name, "") }); recovered == nil {
			t.Errorf("invalid input name %q was declared", name)
		}
	}
}

// A declared input is read into the profile with its fallback, included in the
// container environment and admitted by loadEnvironmentProfile; the same
// variable without the declaration is refused.
func TestDeclaredInputIsReadAndAdmitted(t *testing.T) {
	given := []string{"CEPH_MSGR_TEST_DECLARED_PROBE=1"}
	if _, err := loadEnvironmentProfile(given); err == nil ||
		!strings.Contains(err.Error(), "no fixture input reads CEPH_MSGR_TEST_DECLARED_PROBE") {
		t.Fatal("an undeclared input was admitted:", err)
	}
	in := withInput(t, "declared_probe", "0")
	set, err := loadEnvironmentProfile(given)
	if err != nil || set.input(in) != "1" || set.containerEnvironment()[in.variable] != "1" {
		t.Fatal("the declared input was not read:", set.input(in), err)
	}
	unset, err := loadEnvironmentProfile(nil)
	if err != nil || unset.input(in) != "0" || unset.containerEnvironment()[in.variable] != "0" {
		t.Fatal("the declared input lacks its fallback:", unset.input(in), err)
	}
	if set == unset {
		t.Fatal("the declared input does not distinguish profiles")
	}
	if (profile{}).input(in) != "0" {
		t.Fatal("a profile without the input lacks its fallback")
	}
}

func TestHostRefusesDeclaredInput(t *testing.T) {
	_, err := loadEnvironmentProfile([]string{"CEPH_MSGR_TEST_RUNTIME=host", "CEPH_MSGR_TEST_OSD_LOAD=1"})
	if err == nil || !strings.Contains(err.Error(), "CEPH_MSGR_TEST_OSD_LOAD requires") {
		t.Fatal(err)
	}
}
