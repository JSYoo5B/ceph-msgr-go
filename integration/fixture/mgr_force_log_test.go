package main

import (
	"slices"
	"strings"
	"testing"
)

func TestForceEventsRequireExactPGAndDequeuedEvent(t *testing.T) {
	log := []byte(`10 osd.0 25 handle_fast_force_recovery force_recovery([4.0] recovery)
15 osd.0 25 enqueue_peering_evt 4.0 epoch_sent: 25 epoch_requested: 25 SetForceRecovery
10 osd.0 pg_epoch: 25 pg[14.0( ... )] do_peering_event: epoch_sent: 25 epoch_requested: 25 SetForceRecovery
10 osd.0 pg_epoch: 25 pg[4.0( ... )] do_peering_event: epoch_sent: 25 epoch_requested: 25 SetForceRecovery
10 osd.0 pg_epoch: 25 pg[4.1( ... )] do_peering_event: epoch_sent: 25 epoch_requested: 25 SetForceRecovery
10 osd.0 pg_epoch: 25 pg[4.0( ... )] do_peering_event: epoch_sent: 25 epoch_requested: 25 UnsetForceRecovery
`)
	if got, err := forceEvents(log, "4", "20.2.6"); err != nil || !slices.Equal(got, []string{"SetForceRecovery", "UnsetForceRecovery"}) {
		t.Fatal(got, err)
	}
	bad := append(log, []byte("10 osd.0 pg_epoch: 25 pg[4.0( ... )] do_peering_event: changed SetForceRecovery")...)
	if got, err := forceEvents(bad, "4", "21.2.2"); got != nil || err == nil || !strings.Contains(err.Error(), "21.2.2") || !strings.Contains(err.Error(), "line 7") {
		t.Fatal(got, err)
	}
}
