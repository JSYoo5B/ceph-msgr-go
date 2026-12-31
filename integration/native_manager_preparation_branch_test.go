package integration_test

import (
	"fmt"
	"strings"
	"testing"
)

// TestManagerRestorationBranches checks both native states the MGR
// preparation can meet after the test observed the paused GID missing, with
// the receipts periodic 49143548227 wrote for the re-registered one, and
// rejects every other sequence.
func TestManagerRestorationBranches(t *testing.T) {
	const rejection = "monclient(hunting): handle_auth_bad_method failed to auth with my available methods: (13) Permission denied"
	observed := managerPauseObservation{Epoch: 5, Rejection: rejection}
	line := func(registered bool, gid uint64, action string, epoch uint32, refused string) string {
		return fmt.Sprintf(`{"daemon":"mgr.b","native_rejection":%q,"refused_global_ids":%s,"registered":%t,"gid":%d,"action":%q,"epoch":%d,"available":true,"active_name":"a","active_gid":4167}`,
			rejection, refused, registered, gid, action, epoch)
	}
	missing := line(false, 0, managerRestoreMissing, 5, "[4239]")
	again := line(true, 4239, managerRegisteredRefusal, 6, "[4239]")
	dropped := line(false, 0, managerRestoreMissing, 7, "[4239]")
	for _, c := range []struct {
		name     string
		receipts []string
		branch   string
	}{
		{"missing", []string{missing}, managerBranchMissing},
		{"missing at a later epoch", []string{line(false, 0, managerRestoreMissing, 6, "[4239]")}, managerBranchMissing},
		{"re-registered", []string{again, dropped}, managerBranchReregistered},
		{"no receipt", []string{""}, ""},
		{"registered only", []string{again}, ""},
		{"restored twice", []string{missing, dropped}, ""},
		{"three receipts", []string{again, dropped, dropped}, ""},
		{"a new GID registered", []string{line(true, 4300, managerRegisteredRefusal, 6, "[4239]"), dropped}, ""},
		{"registered at the observed epoch", []string{line(true, 4239, managerRegisteredRefusal, 5, "[4239]"), dropped}, ""},
		{"restored before the drop", []string{again, line(false, 0, managerRestoreMissing, 6, "[4239]")}, ""},
		{"restored while registered", []string{again, line(true, 4239, managerRestoreMissing, 7, "[4239]")}, ""},
		{"another refused GID", []string{line(false, 0, managerRestoreMissing, 5, "[4240]")}, ""},
		{"another daemon", []string{strings.Replace(missing, "mgr.b", "mgr.a", 1)}, ""},
		{"another refusal", []string{strings.Replace(missing, "(13)", "(1)", 1)}, ""},
		{"an earlier epoch", []string{line(false, 0, managerRestoreMissing, 4, "[4239]")}, ""},
		{"other-client action", []string{line(false, 0, "observe native refusal of a non-registered MonClient; registered slot retained", 5, "[4239]")}, ""},
	} {
		branch, err := checkManagerRestoration([]byte(strings.Join(c.receipts, "\n")+"\n"), "b", 4239, observed)
		if c.branch == "" {
			if err == nil {
				t.Errorf("%s: accepted as %q", c.name, branch)
			}
			continue
		}
		if err != nil || branch != c.branch {
			t.Errorf("%s: branch %q, %v; want %q", c.name, branch, err, c.branch)
		}
	}
}

// TestMonClientAuthRefusal checks the two texts of a refusal, and that methods
// without a common one are none.
func TestMonClientAuthRefusal(t *testing.T) {
	const head = "2026-12-30T01:17:27.801+0000 7f663f410100 -1 monclient(hunting): "
	for text, want := range map[string]bool{
		"handle_auth_bad_method failed to auth with my available methods: (13) Permission denied":       true,
		"handle_auth_bad_method failed to auth with my available methods: (95) Operation not supported": false,
		"handle_auth_bad_method server allowed_methods [2] but i only support [2]":                      true,
		"handle_auth_bad_method server allowed_methods [1,2] but i only support [2,4]":                  true,
		"handle_auth_bad_method server allowed_methods [2] but i only support [1]":                      false,
		"handle_auth_bad_method server allowed_methods [2] but i only support [12,22]":                  false,
		"handle_auth_bad_method server allowed_methods [] but i only support [2]":                       false,
		"handle_auth_bad_method server allowed_methods [] but i only support []":                        false,
		"handle_auth_bad_method server allowed_methods [2] and I support [2]":                           false,
		"": false,
	} {
		if got := isMonClientAuthRefusal(head + text); got != want {
			t.Errorf("%q is a refusal: %t", text, got)
		}
	}
}
