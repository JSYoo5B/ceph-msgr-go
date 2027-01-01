package mgr

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
)

// TestRefreshCheckpointsNeedChangedIDs: a republished identical set (a
// higher Generation with the same IDs) is neither a rollover nor a
// refresh; a changed set is, while both sets hold x and differ; equal sets
// are not the rolled state, and a dropped x is a missed window.
func TestRefreshCheckpointsNeedChangedIDs(t *testing.T) {
	set := func(generation uint64, ids ...uint64) presence.RotatingKeys {
		k := presence.RotatingKeys{Generation: generation}
		for _, id := range ids {
			k.Keys = append(k.Keys, presence.RotatingKey{ID: id})
		}
		return k
	}
	initial := []uint64{3, 4, 5}
	if ok, err := refreshRolled(initial, 4, set(2, 3, 4, 5), set(1, 3, 4, 5)); ok || err != nil {
		t.Error("an identical republished set was taken as a rollover", ok, err)
	}
	if ok, err := refreshRolled(initial, 4, set(2, 4, 5, 6), set(1, 3, 4, 5)); !ok || err != nil {
		t.Error("a rolled set holding x was not taken", ok, err)
	}
	if ok, err := refreshRolled(initial, 4, set(2, 4, 5, 6), set(2, 4, 5, 6)); ok || err != nil {
		t.Error("equal sets were taken as the rolled state", ok, err)
	}
	if _, err := refreshRolled(initial, 4, set(3, 5, 6, 7), set(1, 3, 4, 5)); !errors.Is(err, errWindowMissed) {
		t.Error("a dropped x was not a missed window", err)
	}
	if refreshChanged(initial, set(9, 3, 4, 5)) || !refreshChanged(initial, set(2, 5, 6, 7)) {
		t.Error("refresh detection follows Generation instead of the IDs")
	}
}
