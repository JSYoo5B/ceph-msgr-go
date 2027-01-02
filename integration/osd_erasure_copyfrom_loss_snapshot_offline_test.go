package integration_test

import (
	"slices"
	"strings"
	"testing"
)

func TestCopyFromErasureSnapshotLossCells(t *testing.T) {
	head, snapshot := copyErasurePairHeadLossCells(), copyErasurePairSnapshotLossCells()
	var labels []string
	for _, cell := range append(slices.Clone(head), snapshot...) {
		labels = append(labels, cell.label())
	}
	var want []string
	for _, opcode := range []string{"COPY_FROM", "COPY_FROM2"} {
		want = append(want, opcode+"/destination", opcode+"/shard", opcode+"/source", opcode+"/source-pinned")
		for _, lost := range []string{"destination", "replica", "frozen"} {
			want = append(want, opcode+"/"+lost+"-before-commit", opcode+"/"+lost+"-before-commit-pinned")
		}
	}
	for _, opcode := range []string{"COPY_FROM", "COPY_FROM2"} {
		for _, lost := range []string{"destination", "shard", "source", "destination-before-commit", "replica-before-commit", "frozen-before-commit"} {
			want = append(want, opcode+"/snapshot/"+lost, opcode+"/snapshot/"+lost+"-pinned")
		}
	}
	if !slices.Equal(labels, want) || len(want) != 44 {
		t.Fatalf("cells %q", labels)
	}
	for _, cell := range head {
		if cell.snapshot || cell.pinned && cell.lost != "source" && !cell.held() {
			t.Fatalf("head cell %s", cell.label())
		}
	}
	// The held cells are exactly the before-commit ones.
	for _, cell := range append(head, snapshot...) {
		if cell.held() != strings.HasSuffix(cell.lost, "-before-commit") {
			t.Fatalf("held cell %s", cell.label())
		}
	}
	for _, c := range []struct {
		kind copyHeldCopy
		want string
	}{{kind: copyHeldCopy{}, want: ""}, {kind: copyHeldCopy{pinned: true}, want: "-pinned"}, {kind: copyHeldCopy{snapshot: true}, want: "-snap"},
		{kind: copyHeldCopy{snapshot: true, pinned: true}, want: "-snap-pinned"}, {kind: copyHeldCopy{replica: true}, want: "-replica"},
		{kind: copyHeldCopy{snapshot: true, replica: true, pinned: true}, want: "-snap-replica-pinned"}, {kind: copyHeldCopy{frozen: true}, want: "-frozen"},
		{kind: copyHeldCopy{snapshot: true, frozen: true}, want: "-snap-frozen"}} {
		if got := c.kind.suffix(); got != c.want {
			t.Errorf("%+v: suffix %q, want %q", c.kind, got, c.want)
		}
	}
}
