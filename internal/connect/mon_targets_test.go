package connect

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func TestMonitorTargetsPreferHealthyAdmittedTarget(t *testing.T) {
	seed := "192.0.2.1:3300"
	learned := []ceph.Address{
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
	targets, failures := MonTargets([]string{seed}, learned, MonPreference{Admitted: &admitted})
	if len(failures) != 0 || len(targets) != 2 || targets[0] != admitted || !slices.Equal(endpoints(targets[1:]), []string{seed}) {
		t.Fatal("healthy admitted target not first with full identity", targets, failures)
	}
	if targets, _ := MonTargets([]string{seed}, learned, MonPreference{}); targets[0].Endpoint != seed {
		t.Fatal("unhealthy admitted session reordered targets", targets)
	}
	// A target whose full identity is no longer listed is not invented.
	other := admitted
	other.Address.Nonce = 8
	if targets, _ := MonTargets([]string{seed}, learned, MonPreference{Admitted: &other}); len(targets) != 2 || targets[0].Endpoint != seed || slices.Contains(targets, other) {
		t.Fatal("unlisted admitted target was used", targets)
	}
}

func TestMonitorTargetsDeferFailedEndpointAcrossNonces(t *testing.T) {
	const failed, other = "192.0.2.1:3300", "192.0.2.2:3300"
	learned := ceph.Address{Type: ceph.AddressMsgr2, Endpoint: netip.MustParseAddrPort(failed), Nonce: 7}
	targets, errs := MonTargets([]string{failed, other}, []ceph.Address{learned}, MonPreference{Failed: MonTarget{Endpoint: failed}})
	if len(errs) != 0 || len(targets) != 3 || targets[0].Endpoint != other || targets[1].Endpoint != failed || targets[2].Address != learned {
		t.Fatal(targets, errs)
	}
}

func TestMonitorTargetsDeferResolvedIPv6Endpoint(t *testing.T) {
	const seed = "[2001:0db8:0:0::1]:3300"
	_, peer, err := SeedAddress(seed)
	if err != nil {
		t.Fatal(err)
	}
	learned := peer
	learned.Nonce = 7
	other := peer
	other.Endpoint = netip.MustParseAddrPort("[2001:db8::1]:3301")
	pref := MonPreference{Failed: MonTarget{Endpoint: seed, Address: peer}}
	targets, errs := MonTargets([]string{seed, "mon-b.example:3300"}, []ceph.Address{learned, other}, pref)
	if len(errs) != 0 || len(targets) != 4 || targets[0].Endpoint != "mon-b.example:3300" ||
		targets[1].Address != other || targets[2].Endpoint != seed || targets[3].Address != learned {
		t.Fatal(targets, errs)
	}
}

func TestMonitorRefusalsRequireEveryCause(t *testing.T) {
	refusal := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -13}
	both := errors.Join(refusal, fmt.Errorf("second MON: %w", refusal))
	if !AllMonitorsRefused(both) {
		t.Fatal("lost wrapped refusal")
	}
	for _, err := range []error{nil, context.DeadlineExceeded, errors.Join(both, context.DeadlineExceeded), fmt.Errorf("hunt: %w", errors.Join(context.Canceled, both))} {
		if AllMonitorsRefused(err) {
			t.Fatal("inconclusive hunt", err)
		}
	}
}
