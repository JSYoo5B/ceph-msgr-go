package integration_test

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRecoveryPathClassifiesHeldQueries(t *testing.T) {
	parse := func(sample string) pgRecoveryQuery {
		t.Helper()
		var q pgRecoveryQuery
		if err := json.Unmarshal([]byte(sample), &q); err != nil {
			t.Fatal(err)
		}
		return q
	}
	type sampleCase struct {
		sample  string
		victim  int32
		shard   int
		stopped recoveryEversion
		want    string
	}
	cases := map[string]sampleCase{
		"log":              {sample: recoveryLogSample, victim: 0, shard: -1, stopped: recoveryEversion{Epoch: 16, Version: 20}, want: "log"},
		"backfill":         {sample: recoveryBackfillSample, victim: 0, shard: -1, stopped: recoveryEversion{Epoch: 19, Version: 25}, want: "backfill"},
		"erasure log":      {sample: recoveryErasureLogSample, victim: 2, shard: 1, stopped: recoveryEversion{Epoch: 20, Version: 20}, want: "log"},
		"erasure backfill": {sample: recoveryErasureBackfillSample, victim: 2, shard: 1, stopped: recoveryEversion{Epoch: 23, Version: 25}, want: "backfill"},
	}
	for name, c := range cases {
		if path, err := recoveryPath(parse(c.sample), c.victim, c.shard, c.stopped); err != nil || path != c.want {
			t.Errorf("%s: path %q, %v", name, path, err)
		}
	}
	// Each change breaks one condition of the native report.
	for name, change := range map[string]struct {
		sample, old, new string
	}{
		"log victim left the acting set":      {sample: recoveryLogSample, old: `"acting":[1,0]`, new: `"acting":[1]`},
		"log victim left the up set":          {sample: recoveryLogSample, old: `"up":[1,0]`, new: `"up":[1]`},
		"log with a backfill target":          {sample: recoveryLogSample, old: `"backfill_targets":[]`, new: `"backfill_targets":["0"]`},
		"log without recovery progress":       {sample: recoveryLogSample, old: `,"backfill_targets":[]`, new: ``},
		"log peer backfills":                  {sample: recoveryLogSample, old: `"last_backfill":"MAX"`, new: `"last_backfill":"MIN"`},
		"log no longer covers the victim":     {sample: recoveryLogSample, old: `"log_tail":"0'0"`, new: `"log_tail":"17'21"`},
		"log victim already complete":         {sample: recoveryLogSample, old: `"last_complete":"16'20"`, new: `"last_complete":"19'25"`},
		"log victim complete past its stop":   {sample: recoveryLogSample, old: `"last_complete":"16'20"`, new: `"last_complete":"17'21"`},
		"log victim complete before its stop": {sample: recoveryLogSample, old: `"last_complete":"16'20"`, new: `"last_complete":"15'19"`},
		"log clean state":                     {sample: recoveryLogSample, old: `active+recovering+degraded`, new: `active+clean`},
		"log also backfilling":                {sample: recoveryLogSample, old: `active+recovering+degraded`, new: `active+recovering+backfilling+degraded`},
		"log victim not a peer":               {sample: recoveryLogSample, old: `"peer":"0"`, new: `"peer":"3"`},
		"log nothing written":                 {sample: recoveryLogSample, old: `"info":{"last_update":"19'25"`, new: `"info":{"last_update":"16'20"`},
		"backfill victim acting":              {sample: recoveryBackfillSample, old: `"acting":[1]`, new: `"acting":[1,0]`},
		"backfill victim not up":              {sample: recoveryBackfillSample, old: `"up":[1,0]`, new: `"up":[1]`},
		"backfill another target":             {sample: recoveryBackfillSample, old: `"backfill_targets":["0"]`, new: `"backfill_targets":["3"]`},
		"backfill two targets":                {sample: recoveryBackfillSample, old: `"backfill_targets":["0"]`, new: `"backfill_targets":["0","3"]`},
		"backfill no target":                  {sample: recoveryBackfillSample, old: `"backfill_targets":["0"]`, new: `"backfill_targets":[]`},
		"backfill peer complete":              {sample: recoveryBackfillSample, old: `"last_backfill":"MIN"`, new: `"last_backfill":"MAX"`},
		"backfill log still covers":           {sample: recoveryBackfillSample, old: `"log_tail":"26'74"`, new: `"log_tail":"19'25"`},
		"backfill recovering state":           {sample: recoveryBackfillSample, old: `backfilling`, new: `recovering`},
		"erasure log another shard":           {sample: recoveryErasureLogSample, old: `"peer":"2(1)"`, new: `"peer":"2(0)"`},
		"erasure log shard moved":             {sample: recoveryErasureLogSample, old: `"acting":[1,2,0]`, new: `"acting":[2,1,0]`},
		"erasure backfill other target":       {sample: recoveryErasureBackfillSample, old: `"backfill_targets":["2(1)"]`, new: `"backfill_targets":["0(2)"]`},
		"erasure backfill target as shard":    {sample: recoveryErasureBackfillSample, old: `"backfill_targets":["2(1)"]`, new: `"backfill_targets":["2(2)"]`},
		"erasure backfill shard acting":       {sample: recoveryErasureBackfillSample, old: `"acting":[1,2147483647,0]`, new: `"acting":[1,2,0]`},
		"erasure backfill moved up":           {sample: recoveryErasureBackfillSample, old: `"up":[1,2,0]`, new: `"up":[2,1,0]`},
	} {
		edited := strings.Replace(change.sample, change.old, change.new, 1)
		if edited == change.sample {
			t.Fatalf("%s: the change does not apply", name)
		}
		var c sampleCase
		for _, s := range cases {
			if s.sample == change.sample {
				c = s
			}
		}
		if path, err := recoveryPath(parse(edited), c.victim, c.shard, c.stopped); err == nil {
			t.Errorf("%s classified as %q", name, path)
		}
	}
	// osd.0 holds shard 2 of the erasure-coded PG, not the shard that missed
	// the writes.
	if path, err := recoveryPath(parse(recoveryErasureBackfillSample), 0, 2, recoveryEversion{Epoch: 23, Version: 25}); err == nil {
		t.Errorf("osd.0 of shard 2 classified as %q", path)
	}
	for name, want := range map[string][2]int{"0": {0, -1}, "2(1)": {2, 1}, "12(0)": {12, 0}} {
		if osdID, shard, err := pgShardOSD(name); err != nil || int(osdID) != want[0] || shard != want[1] {
			t.Errorf("pgShardOSD(%q) = %d, %d, %v", name, osdID, shard, err)
		}
	}
	for _, name := range []string{"(1)", "1(", "1(x)", "-1", "osd.1"} {
		if _, _, err := pgShardOSD(name); err == nil {
			t.Errorf("pgShardOSD accepted %q", name)
		}
	}
	for _, text := range []string{"19", "a'1", "1'b", "4294967296'1"} {
		if _, err := parseRecoveryEversion(text); err == nil {
			t.Errorf("eversion %q accepted", text)
		}
	}
}

// Only the primary's own reply decides: the info of the pgid itself on the
// first acting member of a replicated PG, or of the first acting shard of a
// non-optimized erasure-coded one.
func TestRecoveryRunTakesOnlyThePrimarysReply(t *testing.T) {
	parse := func(sample string) pgRecoveryQuery {
		var q pgRecoveryQuery
		if err := json.Unmarshal([]byte(sample), &q); err != nil {
			t.Fatal(err)
		}
		return q
	}
	replicated, erasure := &recoveryRun{pgid: "2.0"}, &recoveryRun{pgid: "2.0", erasure: true}
	withInfo := func(sample, pgid string) string {
		return strings.Replace(sample, `"info":{`, `"info":{"pgid":"`+pgid+`",`, 1)
	}
	for name, c := range map[string]struct {
		run    *recoveryRun
		sample string
		want   bool
	}{
		"replicated primary":           {run: replicated, sample: withInfo(recoveryLogSample, "2.0"), want: true},
		"replicated replica":           {run: replicated, sample: strings.Replace(withInfo(recoveryLogSample, "2.0"), `"osd":1`, `"osd":0`, 1), want: false},
		"replicated another pg":        {run: replicated, sample: withInfo(recoveryLogSample, "2.1"), want: false},
		"replicated without info pgid": {run: replicated, sample: recoveryLogSample, want: false},
		"erasure primary shard":        {run: erasure, sample: withInfo(recoveryErasureLogSample, "2.0s0"), want: true},
		"erasure another shard's info": {run: erasure, sample: withInfo(recoveryErasureLogSample, "2.0s1"), want: false},
		"erasure replica":              {run: erasure, sample: strings.Replace(withInfo(recoveryErasureLogSample, "2.0s1"), `"osd":1`, `"osd":2`, 1), want: false},
		"erasure after the primary":    {run: erasure, sample: strings.Replace(strings.Replace(withInfo(recoveryErasureLogSample, "2.0s1"), `"osd":1`, `"osd":2`, 1), `"acting":[1,2,0]`, `"acting":[2147483647,2,0]`, 1), want: true},
		"erasure outside the acting":   {run: erasure, sample: strings.Replace(withInfo(recoveryErasureLogSample, "2.0s0"), `"osd":1`, `"osd":5`, 1), want: false},
	} {
		if got := c.run.fromPrimary(parse(c.sample)); got != c.want {
			t.Errorf("%s: fromPrimary %t, want %t", name, got, c.want)
		}
	}
}
