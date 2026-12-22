package main

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestPeeringDiscardCount(t *testing.T) {
	const line = "osd.0 pg_epoch: 35 pg[4.0( empty )]  can_discard_replica_op dead for 'get_down_at' 3"
	log := strings.Join([]string{line, line + "0", strings.Replace(line, "4.0(", "14.0(", 1), strings.Replace(line, "get_down_at", "nextmap", 1)}, "\n")
	if n, err := peeringDiscardCount(strings.NewReader(log), 4, 3, len(log)); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if _, err := peeringDiscardCount(strings.NewReader(log), 4, 3, len(log)-1); !errors.Is(err, errContainerLogExceedsBound) {
		t.Fatal(err)
	}
}

func TestPeeringRestartTicketWindow(t *testing.T) {
	p := profile{osd: true, osdProfile: "legacy-v6", osdReplicas: "3", osdStore: "bluestore", runtime: "container", testRun: "^TestCephOSDRolePeeringIntegration$", capabilities: "osd-peering-faults"}
	if a, s := fixtureTicketTTLs(p); a != 120*time.Second || s != a {
		t.Fatal(a, s)
	}
	p.capabilities = ""
	if a, s := fixtureTicketTTLs(p); a != 12*time.Second || s != a {
		t.Fatal(a, s)
	}
}
