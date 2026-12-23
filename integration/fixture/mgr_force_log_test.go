package main

import (
	"slices"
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
	if got := forceEvents(log, "4"); !slices.Equal(got, []string{"SetForceRecovery", "UnsetForceRecovery"}) {
		t.Fatal(got)
	}
}
