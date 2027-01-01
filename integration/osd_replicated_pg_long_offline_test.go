package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

func TestReplicatedPGFixtureProfiles(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile control.OSDProfile
		ok      bool
	}{
		{name: "replicated-pg-v8", profile: control.OSDProfileReplicatedPG, ok: true},
		{name: "replicated-pg-reply-v8", profile: control.OSDProfileReplicatedPGReplyV8, ok: true},
		{name: "replicated-pg-request-v9-reply-v8", profile: control.OSDProfileReplicatedPGRequestV9ReplyV8, ok: true},
		{name: "", profile: 0, ok: false},
		{name: "legacy-v6", profile: 0, ok: false},
		{name: "replicated-pg-reply-v9", profile: 0, ok: false},
		{name: "replicated-pg-request-v9", profile: 0, ok: false},
		{name: "REPLICATED-PG-REPLY-V8", profile: 0, ok: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile, ok := replicatedPGProfile(tc.name)
			if ok != tc.ok || ok && profile != tc.profile {
				t.Fatalf("fixture profile %q: got %d/%t, want %d/%t", tc.name, profile, ok, tc.profile, tc.ok)
			}
		})
	}
}
