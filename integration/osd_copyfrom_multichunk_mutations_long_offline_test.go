package integration_test

import (
	"encoding/json"
	"slices"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

func TestCopyFromChunkMutationJudgements(t *testing.T) {
	entries, _ := copyThreeChunkSource()
	stop := copyOmapStop(multiChunkLimit, entries)
	ops, model, header := copyOmapEdit(entries, stop)
	if len(ops) != 3 || len(model) != len(entries)-1 || string(model[entries[stop].Key]) != "edited between chunks" || string(model[entries[47].Key]) != "edited last entry" ||
		len(header) == 0 || ops[1].Omap.Keys[0] != entries[40].Key {
		t.Fatalf("OMAP edit misjudged: %d ops, %d entries", len(ops), len(model))
	}
	if _, ok := model[entries[40].Key]; ok || stop >= 40 {
		t.Fatal("the removed entry is still in the model, or not after the stop entry")
	}

	// A pinned cell asserts the copied version from the first copy-get on;
	// an unversioned one sends no version and asserts none first.
	request := osd.Request{Operations: []osd.Operation{{Code: osd.CopyFrom}}}
	if first := pinCopy(&request, false, 7); first != 0 || request.Operations[0].CopyFrom.SourceVersion != 0 {
		t.Fatal("unversioned copy pinned")
	}
	if first := pinCopy(&request, true, 7); first != 7 || request.Operations[0].CopyFrom.SourceVersion != 7 {
		t.Fatal("pinned copy not pinned to the copied version")
	}
	for cell, want := range map[string]string{
		(copyOmapEditCell{copyPrimaryChangeCase: copyPrimaryChangeCases[0], snapshot: false, pinned: false}).label():                   "COPY_FROM/head",
		(copyOmapEditCell{copyPrimaryChangeCase: copyPrimaryChangeCases[1], snapshot: true, pinned: true}).label():                     "COPY_FROM2/snapshot-pinned",
		(copyRemovalCell{copyPrimaryChangeCase: copyPrimaryChangeCases[0], removal: "head-of-head-source", pinned: true}).label():      "COPY_FROM/head-of-head-source-pinned",
		(copyRemovalCell{copyPrimaryChangeCase: copyPrimaryChangeCases[1], removal: "head-of-snapshot-source", pinned: false}).label(): "COPY_FROM2/head-of-snapshot-source",
	} {
		if cell != want {
			t.Errorf("cell label %q, want %q", cell, want)
		}
	}

	if code, user := copyRemovalAnswer("head-of-snapshot-source", 7); code != 0 || user != 7 {
		t.Fatal("head removal of a snapshot source misjudged")
	}
	for _, removal := range []string{"head-of-head-source", "snapshot-of-snapshot-source"} {
		if code, _ := copyRemovalAnswer(removal, 7); code != -2 {
			t.Fatal("removal misjudged:", removal)
		}
		if (copyRemovalCell{removal: removal}).snapshot() != (removal != "head-of-head-source") {
			t.Fatal("removal source misjudged:", removal)
		}
	}

	failed := osd.Reply{Code: -2, Transaction: 7, Operations: []osd.OperationResult{{Result: -115}}}
	if err := judgeChunkAnswer(-2, failed, 7, 0); err != nil {
		t.Fatal("removed source refused:", err)
	}
	done := osd.Reply{Code: 0, Transaction: 7, Flags: cephosd.FlagOnDisk, UserVersion: 3, Operations: []osd.OperationResult{{Result: 0}}}
	if err := judgeChunkAnswer(0, done, 7, 3); err != nil {
		t.Fatal("copy refused:", err)
	}
	for name, c := range map[string]struct {
		want int32
		edit func(*osd.Reply)
	}{
		"failure copied":       {want: -2, edit: func(r *osd.Reply) { r.Code, r.Operations[0].Result = 0, 0 }},
		"another failure":      {want: -2, edit: func(r *osd.Reply) { r.Code = -34 }},
		"failure per-op":       {want: -2, edit: func(r *osd.Reply) { r.Operations[0].Result = -2 }},
		"failure another tid":  {want: -2, edit: func(r *osd.Reply) { r.Transaction = 8 }},
		"failure retried":      {want: -2, edit: func(r *osd.Reply) { r.RetryAttempt = 1 }},
		"failure two ops":      {want: -2, edit: func(r *osd.Reply) { r.Operations = append(r.Operations, r.Operations[0]) }},
		"copy failed":          {want: 0, edit: func(r *osd.Reply) { r.Code, r.Operations[0].Result = -2, -115 }},
		"copy another version": {want: 0, edit: func(r *osd.Reply) { r.UserVersion = 4 }},
		"copy uncommitted":     {want: 0, edit: func(r *osd.Reply) { r.Flags = 0 }},
		"copy per-op":          {want: 0, edit: func(r *osd.Reply) { r.Operations[0].Result = -115 }},
		"copy another tid":     {want: 0, edit: func(r *osd.Reply) { r.Transaction = 9 }},
	} {
		r := failed
		if c.want == 0 {
			r = done
		}
		r.Operations = slices.Clone(r.Operations)
		c.edit(&r)
		if judgeChunkAnswer(c.want, r, 7, 3) == nil {
			t.Error("chunk answer accepted:", name)
		}
	}

	var listing snapCLIListing
	if err := json.Unmarshal([]byte(`{"name":"src","seq":5,"clones":[{"id":4,"snapshots":[{"id":3,"name":"3"},{"id":4,"name":"4"}],"size":65536,"overlaps":[]},{"id":"head","snapshots":[],"size":0,"overlaps":[]}]}`), &listing); err != nil {
		t.Fatal(err)
	}
	if !cloneListed(listing, 3) || !cloneListed(listing, 4) || cloneListed(listing, 5) || cloneListed(snapCLIListing{}, 3) {
		t.Fatal("listed clone misjudged")
	}
}
