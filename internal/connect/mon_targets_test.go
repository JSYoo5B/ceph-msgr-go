package connect

import (
	"net/netip"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
)

func TestMonitorTargetsPreferHealthyAdmittedTarget(t *testing.T) {
	seed := "192.0.2.1:3300"
	learned := []msgr.Address{
		{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")},
		{Type: 2, Nonce: 7, Endpoint: netip.MustParseAddrPort("[2001:db8::3]:3300"), ScopeID: 4},
	}
	admitted := MonTarget{Endpoint: DialAddress(learned[1]), Address: learned[1]}
	endpoints := func(targets []MonTarget) []string {
		var out []string
		for _, target := range targets {
			out = append(out, target.Endpoint)
		}
		return out
	}
	targets, failures := MonTargets([]string{seed}, learned, admitted, true)
	if len(failures) != 0 || len(targets) != 3 || targets[0] != admitted || !slices.Equal(endpoints(targets[1:]), []string{seed, "192.0.2.1:3300"}) {
		t.Fatal("healthy admitted target not first with full identity", targets, failures)
	}
	if targets, _ := MonTargets([]string{seed}, learned, admitted, false); targets[0].Endpoint != seed {
		t.Fatal("unhealthy admitted session reordered targets", targets)
	}
	// A target whose full identity is no longer listed is not invented.
	other := admitted
	other.Address.Nonce = 8
	if targets, _ := MonTargets([]string{seed}, learned, other, true); len(targets) != 3 || targets[0].Endpoint != seed || slices.Contains(targets, other) {
		t.Fatal("unlisted admitted target was used", targets)
	}
}
