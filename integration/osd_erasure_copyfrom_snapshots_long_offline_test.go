package integration_test

import (
	"testing"
)

func TestCopyFromErasureSnapshotJudgements(t *testing.T) {
	for _, c := range []struct {
		label string
		want  string
	}{
		{label: copyErasureSnapshotCell{copyPrimaryChangeCase: copyPrimaryChangeCases[0], pinned: false}.label(), want: "COPY_FROM/snapshot-head-change"},
		{label: copyErasureSnapshotCell{copyPrimaryChangeCase: copyPrimaryChangeCases[1], pinned: true}.label(), want: "COPY_FROM2/snapshot-head-change-pinned"},
		{label: copyErasureToErasureCell{copyPrimaryChangeCase: copyPrimaryChangeCases[0], source: "data", pinned: false}.label(), want: "COPY_FROM/data"},
		{label: copyErasureToErasureCell{copyPrimaryChangeCase: copyPrimaryChangeCases[1], source: "snapshot-head-change", pinned: true}.label(), want: "COPY_FROM2/snapshot-head-change-pinned"},
	} {
		if c.label != c.want {
			t.Errorf("label %q, want %q", c.label, c.want)
		}
	}
	for source, want := range map[string]struct {
		code int32
		user uint64
	}{"data": {code: 0, user: 7}, "head-change": {code: -34, user: 0}, "snapshot-head-change": {code: 0, user: 7}} {
		if code, user := copyErasureToErasureAnswer(source, 7); code != want.code || user != want.user {
			t.Errorf("%s answered %d with user %d; want %d with %d", source, code, user, want.code, want.user)
		}
	}
	// The k=3 destination's max, not the k=2 source's stripe, bounds every
	// copy-get of an EC-to-EC copy.
	if got := erasureCopyGetMax(erasureFacts{chunk: 4096}, erasureK3M1); got != 36864 {
		t.Fatalf("EC-to-EC copy-get max %d, want 36864", got)
	}
}
