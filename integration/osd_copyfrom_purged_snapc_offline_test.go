package integration_test

import (
	"testing"
)

func TestCopyPurgedComparable(t *testing.T) {
	for _, tc := range []struct {
		pg, osdmap int64
		want       bool
	}{
		{pg: 380, osdmap: 380, want: true},
		{pg: 379, osdmap: 380, want: true},
		// The observation of a hosted run that read as "queued": the PG had
		// applied map 382, the dump was map 381.
		{pg: 382, osdmap: 381, want: false},
	} {
		s := copyPurgedTrimState{Epoch: tc.pg, OSDMapEpoch: tc.osdmap}
		if got := copyPurgedComparable(s); got != tc.want {
			t.Fatalf("PG epoch %d, OSDMap epoch %d: comparable %v, want %v", tc.pg, tc.osdmap, got, tc.want)
		}
	}
}

func TestCopyPurgedPhase(t *testing.T) {
	for _, tc := range []struct {
		trim, purged, queue []uint64
		want                string
	}{
		{trim: nil, purged: nil, queue: []uint64{5}, want: "queued"},
		{trim: []uint64{5}, purged: nil, queue: []uint64{5}, want: "pending"},
		{trim: nil, purged: []uint64{4, 5}, queue: []uint64{5}, want: "purged"},
		{trim: nil, purged: []uint64{5}, queue: []uint64{4}, want: "unqueued"},
		{trim: nil, purged: []uint64{4}, queue: nil, want: "pruned"},
		{trim: []uint64{5}, purged: []uint64{5}, queue: []uint64{5}, want: ""},
		{trim: []uint64{5}, purged: nil, queue: nil, want: ""},
		{trim: []uint64{5}, purged: []uint64{5}, queue: nil, want: ""},
	} {
		s := copyPurgedTrimState{SnapTrimQueue: tc.trim, PurgedSnaps: tc.purged, RemovedSnapQueue: tc.queue}
		if got := copyPurgedPhase(s, 5); got != tc.want {
			t.Fatalf("%+v: phase %q, want %q", tc, got, tc.want)
		}
	}
}
