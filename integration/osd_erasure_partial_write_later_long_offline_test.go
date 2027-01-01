package integration_test

import (
	"bytes"
	"reflect"
	"slices"
	"strconv"
	"testing"
)

func TestShardLogObservation(t *testing.T) {
	const object = "3:e65c9b8f:::obj:head"
	// The shapes a clean PG can show for a full write, a partial overwrite
	// that leaves shard 1 out and a later write that names every shard.
	for name, c := range map[string]struct {
		held       [3]bool
		head, last string
		writes     int
		want       shardLogState
		text       string
	}{
		"a holder of every write":             {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", writes: 3, want: shardLogState{Held: []bool{true, true, true}, Head: "25'3", Past: false}, text: "holds #1 #2 #3, head 25'3 at its last entry"},
		"left out of the overwrite":           {held: [3]bool{true, false, false}, head: "25'1", last: "25'1", writes: 2, want: shardLogState{Held: []bool{true, false}, Head: "25'1", Past: false}, text: "holds #1, head 25'1 at its last entry"},
		"left out, then named":                {held: [3]bool{true, false, true}, head: "25'3", last: "25'3", writes: 3, want: shardLogState{Held: []bool{true, false, true}, Head: "25'3", Past: false}, text: "holds #1 #3, head 25'3 at its last entry"},
		"left out, head advanced by peering":  {held: [3]bool{true, false, false}, head: "25'2", last: "25'1", writes: 2, want: shardLogState{Held: []bool{true, false}, Head: "25'2", Past: true}, text: "holds #1, head 25'2 past its last entry"},
		"a holder of the first two":           {held: [3]bool{true, true, false}, head: "25'2", last: "25'2", writes: 2, want: shardLogState{Held: []bool{true, true}, Head: "25'2", Past: false}, text: "holds #1 #2, head 25'2 at its last entry"},
		"head advanced over two left-out":     {held: [3]bool{true, false, false}, head: "25'3", last: "25'1", writes: 3, want: shardLogState{Held: []bool{true, false, false}, Head: "25'3", Past: true}, text: "holds #1, head 25'3 past its last entry"},
		"head advanced to the first left-out": {held: [3]bool{true, false, false}, head: "25'2", last: "25'1", writes: 3, want: shardLogState{Held: []bool{true, false, false}, Head: "25'2", Past: true}, text: "holds #1, head 25'2 past its last entry"},
	} {
		shard, locations, writes := shardLogReceipt(c.held, c.head, c.last)
		got, err := shardLogObservation(shard, locations[:c.writes], object, writes[:c.writes], 4)
		if err != nil || !reflect.DeepEqual(got, c.want) || got.String() != c.text {
			t.Errorf("%s: %+v %q %v", name, got, got, err)
		}
	}
	failed, one := -5, 1
	type edit func(*shardHistoryShard, [][]pgHistoryLocation, []shardWrite)
	// Everything else contradicts the acknowledged writes and is never
	// reported as an entry that is merely not held.
	for name, c := range map[string]struct {
		held       [3]bool
		head, last string
		edit       edit
	}{
		"the first write is not held":       {held: [3]bool{false, true, true}, head: "25'3", last: "25'3", edit: func(*shardHistoryShard, [][]pgHistoryLocation, []shardWrite) {}},
		"no write is held":                  {held: [3]bool{}, head: "25'1", last: "0'0", edit: func(*shardHistoryShard, [][]pgHistoryLocation, []shardWrite) {}},
		"a write twice":                     {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) { l[1] = append(l[1], l[1][0]) }},
		"a write only among the duplicates": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) { l[1][0].Tier = "dups" }},
		"a write as an extra request ID":    {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) { l[2][0].ExtraIndex = &one }},
		"a write failed":                    {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) { l[2][0].ReturnCode = &failed }},
		"a write without a return code":     {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) { l[0][0].ReturnCode = nil }},
		"a write is a delete":               {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) { l[2][0].Op = "delete" }},
		"a write on another object": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) {
			l[2][0].Object = "3:e65c9b8f:::other:head"
		}},
		"a write at another version": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) { l[2][0].Version = "25'4" }},
		"writes in another order": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) {
			l[1][0].Index, l[2][0].Index = 2, 1
		}},
		"a write beyond the entry list": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.Entries = s.Entries[:2] }},
		"entry list at another version": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.Entries[1].Version = "25'4" }},
		"a foreign entry between two writes": {held: [3]bool{true, false, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, l [][]pgHistoryLocation, _ []shardWrite) {
			s.Entries = []shardLogEntry{s.Entries[0], {Version: "25'2", WrittenShards: []int{0, 2, 3}}, s.Entries[1]}
			s.LogEntries, l[2][0].Index = 3, 2
		}},
		"a foreign entry after the writes": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) {
			s.Entries, s.LogEntries = append(s.Entries, shardLogEntry{Version: "25'4"}), 4
		}},
		"entry count differs from the list": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.LogEntries = 4 }},
		"the overwrite names every shard":   {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.Entries[1].WrittenShards = nil }},
		"the overwrite names the left-out": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) {
			s.Entries[1].WrittenShards = []int{0, 1, 2, 3}
		}},
		"the later write names three shards": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) {
			s.Entries[2].WrittenShards = []int{0, 2, 3}
		}},
		"the full write names three shards": {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) {
			s.Entries[0].WrittenShards = []int{0, 2, 3}
		}},
		"a write that names no shard":         {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(_ *shardHistoryShard, _ [][]pgHistoryLocation, w []shardWrite) { w[2].named = nil }},
		"head behind the last entry":          {held: [3]bool{true, true, true}, head: "25'2", last: "25'3", edit: func(*shardHistoryShard, [][]pgHistoryLocation, []shardWrite) {}},
		"head ahead, not reported as past":    {held: [3]bool{true, false, false}, head: "25'2", last: "25'1", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.HeadPastEntries = false }},
		"reported past at its last entry":     {held: [3]bool{true, false, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.HeadPastEntries = true }},
		"last entry is not the last held":     {held: [3]bool{true, false, true}, head: "25'3", last: "25'1", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.HeadPastEntries = false }},
		"head past the entries at no write":   {held: [3]bool{true, false, false}, head: "25'4", last: "25'1", edit: func(*shardHistoryShard, [][]pgHistoryLocation, []shardWrite) {}},
		"head past the entries, older epoch":  {held: [3]bool{true, false, false}, head: "24'2", last: "25'1", edit: func(*shardHistoryShard, [][]pgHistoryLocation, []shardWrite) {}},
		"head past, at an earlier held write": {held: [3]bool{true, true, true}, head: "25'2", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.HeadPastEntries = true }},
		"head before a later held write":      {held: [3]bool{true, false, true}, head: "25'2", last: "25'3", edit: func(*shardHistoryShard, [][]pgHistoryLocation, []shardWrite) {}},
		"last_update behind the head":         {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.LastUpdate = "25'2" }},
		"last_complete behind the head":       {held: [3]bool{true, false, false}, head: "25'2", last: "25'1", edit: func(s *shardHistoryShard, _ [][]pgHistoryLocation, _ []shardWrite) { s.LastComplete = "25'1" }},
	} {
		shard, locations, writes := shardLogReceipt(c.held, c.head, c.last)
		c.edit(&shard, locations, writes)
		if got, err := shardLogObservation(shard, locations, object, writes, 4); err == nil || !reflect.DeepEqual(got, shardLogState{}) {
			t.Errorf("contradictory shard log classified as %q: %s", got, name)
		}
	}
	shard, locations, writes := shardLogReceipt([3]bool{true, true, true}, "25'3", "25'3")
	for name, call := range map[string]func() (shardLogState, error){
		"no write":             func() (shardLogState, error) { return shardLogObservation(shard, nil, object, nil, 4) },
		"fewer position lists": func() (shardLogState, error) { return shardLogObservation(shard, locations[:2], object, writes, 4) },
		"more position lists":  func() (shardLogState, error) { return shardLogObservation(shard, locations, object, writes[:2], 4) },
		"one shard":            func() (shardLogState, error) { return shardLogObservation(shard, locations, object, writes, 1) },
		"another object": func() (shardLogState, error) {
			return shardLogObservation(shard, locations, "3:e65c9b8f:::other:head", writes, 4)
		},
		"a pool of another width":   func() (shardLogState, error) { return shardLogObservation(shard, locations, object, writes, 5) },
		"a pool of the named width": func() (shardLogState, error) { return shardLogObservation(shard, locations, object, writes, 3) },
	} {
		if got, err := call(); err == nil || !reflect.DeepEqual(got, shardLogState{}) {
			t.Errorf("shard log accepted: %s: %q", name, got)
		}
	}
}

// TestNonprimarySpan restates the later write's plan on each width: it
// names every shard and touches each nonprimary data shard's chunk.
func TestNonprimarySpan(t *testing.T) {
	tail := []byte("later\x00\xffwrite")
	for _, w := range []erasureWidth{erasureK2M2, erasureK3M1, erasureK4M2} {
		const chunk = 4096
		stripe := uint64(chunk * w.k)
		offset, data := nonprimarySpan(chunk, w.k, tail)
		if w.k == 2 && !bytes.Equal(data, tail) {
			t.Fatalf("%s: the k=2 later write is not the tail alone: %d bytes", w, len(data))
		}
		written, skipped, err := partialWritePlan(w.k, w.m, w.nonprimaryShards(true), stripe, 2*stripe, offset, uint64(len(data)))
		if err != nil || len(skipped) != 0 || len(written) != w.size() {
			t.Fatalf("%s: [%d,+%d) names %v and leaves out %v: %v", w, offset, len(data), written, skipped, err)
		}
		if last := offset + uint64(len(data)) - 1; last/chunk != uint64(w.k-1) || offset/chunk != 1 {
			t.Fatalf("%s: [%d,+%d) does not run from shard 1's chunk into shard %d's", w, offset, len(data), w.k-1)
		}
	}
}

func TestShardLogExpected(t *testing.T) {
	all := []int{0, 1, 2, 3}
	full, patch, later := shardWrite{label: "full write", version: "25'1", named: all}, shardWrite{label: "partial overwrite", version: "25'2", named: []int{0, 2, 3}}, shardWrite{label: "later write", version: "28'3", named: all}
	for name, c := range map[string]struct {
		writes []shardWrite
		shard  int
		peered bool
		want   shardLogState
	}{
		"holder after the overwrite":             {writes: []shardWrite{full, patch}, shard: 0, peered: false, want: shardLogState{Held: []bool{true, true}, Head: "25'2", Past: false}},
		"parity holder after the overwrite":      {writes: []shardWrite{full, patch}, shard: 3, peered: false, want: shardLogState{Held: []bool{true, true}, Head: "25'2", Past: false}},
		"left-out shard after the overwrite":     {writes: []shardWrite{full, patch}, shard: 1, peered: false, want: shardLogState{Held: []bool{true, false}, Head: "25'1", Past: false}},
		"holder after a peering":                 {writes: []shardWrite{full, patch}, shard: 2, peered: true, want: shardLogState{Held: []bool{true, true}, Head: "25'2", Past: false}},
		"left-out shard after a peering":         {writes: []shardWrite{full, patch}, shard: 1, peered: true, want: shardLogState{Held: []bool{true, false}, Head: "25'2", Past: true}},
		"left-out shard after a later write":     {writes: []shardWrite{full, patch, later}, shard: 1, peered: false, want: shardLogState{Held: []bool{true, false, true}, Head: "28'3", Past: false}},
		"left-out shard, later write, peered":    {writes: []shardWrite{full, patch, later}, shard: 1, peered: true, want: shardLogState{Held: []bool{true, false, true}, Head: "28'3", Past: false}},
		"holder after a later write":             {writes: []shardWrite{full, patch, later}, shard: 0, peered: false, want: shardLogState{Held: []bool{true, true, true}, Head: "28'3", Past: false}},
		"left out twice, peered":                 {writes: []shardWrite{full, patch, {label: "second overwrite", version: "25'3", named: []int{0, 2, 3}}}, shard: 1, peered: true, want: shardLogState{Held: []bool{true, false, false}, Head: "25'3", Past: true}},
		"left out twice, not peered":             {writes: []shardWrite{full, patch, {label: "second overwrite", version: "25'3", named: []int{0, 2, 3}}}, shard: 1, peered: false, want: shardLogState{Held: []bool{true, false, false}, Head: "25'1", Past: false}},
		"only the full write, peered":            {writes: []shardWrite{full}, shard: 1, peered: true, want: shardLogState{Held: []bool{true}, Head: "25'1", Past: false}},
		"another shard left out of k=4 writes":   {writes: []shardWrite{{label: "full write", version: "9'1", named: []int{0, 1, 2, 3, 4, 5}}, {label: "overwrite", version: "9'2", named: []int{0, 2, 4, 5}}}, shard: 3, peered: true, want: shardLogState{Held: []bool{true, false}, Head: "9'2", Past: true}},
		"a touched shard of the same k=4 writes": {writes: []shardWrite{{label: "full write", version: "9'1", named: []int{0, 1, 2, 3, 4, 5}}, {label: "overwrite", version: "9'2", named: []int{0, 2, 4, 5}}}, shard: 2, peered: true, want: shardLogState{Held: []bool{true, true}, Head: "9'2", Past: false}},
	} {
		shards := len(c.writes[0].named)
		if got, err := shardLogExpected(c.writes, c.shard, shards, c.peered); err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %+v %v", name, got, err)
		}
	}
	for name, c := range map[string]struct {
		writes        []shardWrite
		shard, shards int
	}{
		"no write":                          {writes: nil, shard: 1, shards: 4},
		"a shard beyond the pool":           {writes: []shardWrite{full, patch}, shard: 4, shards: 4},
		"a negative shard":                  {writes: []shardWrite{full, patch}, shard: -1, shards: 4},
		"first write names three shards":    {writes: []shardWrite{patch, full}, shard: 1, shards: 4},
		"first write of a narrower pool":    {writes: []shardWrite{full, patch}, shard: 1, shards: 5},
		"first write names too many":        {writes: []shardWrite{full, patch}, shard: 1, shards: 3},
		"first write names no shard at all": {writes: []shardWrite{{label: "full write", version: "25'1", named: nil}}, shard: 0, shards: 4},
	} {
		if got, err := shardLogExpected(c.writes, c.shard, c.shards, true); err == nil || !reflect.DeepEqual(got, shardLogState{}) {
			t.Errorf("expectation built: %s: %+v", name, got)
		}
	}
	// What the observation accepts for a shard is what the expectation
	// states for it, for every selection the two controls capture.
	for _, c := range []struct {
		held       [3]bool
		head, last string
		writes     int
		peered     bool
	}{
		{held: [3]bool{true, false, false}, head: "25'1", last: "25'1", writes: 2, peered: false},
		{held: [3]bool{true, false, false}, head: "25'2", last: "25'1", writes: 2, peered: true},
		{held: [3]bool{true, false, true}, head: "25'3", last: "25'3", writes: 3, peered: false},
	} {
		shard, locations, writes := shardLogReceipt(c.held, c.head, c.last)
		observed, err := shardLogObservation(shard, locations[:c.writes], "3:e65c9b8f:::obj:head", writes[:c.writes], 4)
		expected, wantErr := shardLogExpected(writes[:c.writes], 1, 4, c.peered)
		if err != nil || wantErr != nil || !reflect.DeepEqual(observed, expected) {
			t.Errorf("observation %+v (%v) differs from the expectation %+v (%v)", observed, err, expected, wantErr)
		}
		// The same receipt under the other peering assumption must differ
		// whenever the shard was left out of the last write.
		if other, _ := shardLogExpected(writes[:c.writes], 1, 4, !c.peered); c.writes == 2 && reflect.DeepEqual(observed, other) {
			t.Errorf("observation %+v also equals the expectation for peered=%t", observed, !c.peered)
		}
	}
	record := []shardPartialWrite{{Shard: 1, From: "25'1", To: "25'2"}}
	reset := []shardPartialWrite{{Shard: 1, From: "25'3", To: "25'3"}}
	for name, c := range map[string]struct {
		got     []shardPartialWrite
		allowed [][]shardPartialWrite
		want    bool
	}{
		"the one allowed list":         {got: record, allowed: [][]shardPartialWrite{record}, want: true},
		"the second allowed list":      {got: reset, allowed: [][]shardPartialWrite{record, reset}, want: true},
		"no record where none allowed": {got: nil, allowed: [][]shardPartialWrite{nil}, want: true},
		"an empty list for none":       {got: []shardPartialWrite{}, allowed: [][]shardPartialWrite{nil}, want: true},
		"no record where one required": {got: nil, allowed: [][]shardPartialWrite{record}, want: false},
		"a record where none allowed":  {got: record, allowed: [][]shardPartialWrite{nil}, want: false},
		"another range":                {got: []shardPartialWrite{{Shard: 1, From: "25'1", To: "25'3"}}, allowed: [][]shardPartialWrite{record, reset}, want: false},
		"another shard":                {got: []shardPartialWrite{{Shard: 2, From: "25'1", To: "25'2"}}, allowed: [][]shardPartialWrite{record}, want: false},
		"both records":                 {got: append(slices.Clone(record), reset...), allowed: [][]shardPartialWrite{record, reset}, want: false},
		"nothing allowed":              {got: nil, allowed: nil, want: false},
	} {
		if got := partialWriteRecordsAmong(c.got, c.allowed...); got != c.want {
			t.Errorf("%s: %t", name, got)
		}
	}
}

func TestCheckPGInterval(t *testing.T) {
	receipt, route := pgIntervalChange()
	if err := checkPGInterval(receipt, route); err != nil {
		t.Fatal("settled interval change refused:", err)
	}
	// The interval may start at the very epoch of the settled placement,
	// and the requests may have used an older epoch of the same placement.
	edge, _ := pgIntervalChange()
	edge.Observation.Query.SameIntervalSince = 28
	older := route
	older.Epoch = 24
	if err := checkPGInterval(edge, older); err != nil {
		t.Error("interval that starts at the settled epoch refused:", err)
	}
	failed := -11
	for name, edit := range map[string]func(*pgIntervalReceipt){
		"not settled":                      func(r *pgIntervalReceipt) { r.Settled = false },
		"a recorded failure":               func(r *pgIntervalReceipt) { r.Failures = []string{"the PG has a pg_temp"} },
		"a show receipt":                   func(r *pgIntervalReceipt) { r.Action = "show" },
		"no command sent":                  func(r *pgIntervalReceipt) { r.CommandSent = false },
		"no command code":                  func(r *pgIntervalReceipt) { r.CommandCode = nil },
		"command refused":                  func(r *pgIntervalReceipt) { r.CommandCode = &failed },
		"command for another PG":           func(r *pgIntervalReceipt) { r.Command["pgid"] = "3.6" },
		"another command":                  func(r *pgIntervalReceipt) { r.Command["prefix"] = "osd out" },
		"a command with one more argument": func(r *pgIntervalReceipt) { r.Command["force"] = "true" },
		"no command":                       func(r *pgIntervalReceipt) { r.Command = nil },
		"no observation counted":           func(r *pgIntervalReceipt) { r.Observations = 0 },
		"origin on another primary":        func(r *pgIntervalReceipt) { r.Origin.PrimaryID, r.Origin.ID = 1, 1 },
		"origin in another PG":             func(r *pgIntervalReceipt) { r.Origin.PGID = "3.6" },
		"origin in another acting order":   func(r *pgIntervalReceipt) { r.Origin.Acting = []int32{3, 1, 2, 0} },
		"origin at another address":        func(r *pgIntervalReceipt) { r.Origin.Address = "v2:192.0.2.7:6801/2" },
		"origin older than the requests":   func(r *pgIntervalReceipt) { r.Origin.Epoch = 24 },
		"origin observed at another epoch": func(r *pgIntervalReceipt) { r.OriginObservation.Before.Epoch, r.OriginObservation.After.Epoch = 26, 26 },
		"origin placement moved":           func(r *pgIntervalReceipt) { r.OriginObservation.After.Epoch = 26 },
		"origin without a placement":       func(r *pgIntervalReceipt) { r.OriginObservation.Before = nil },
		"origin without a query":           func(r *pgIntervalReceipt) { r.OriginObservation.Query = nil },
		"origin not clean":                 func(r *pgIntervalReceipt) { r.OriginObservation.Query.State = "active+clean+scrubbing" },
		"origin interval after its epoch": func(r *pgIntervalReceipt) {
			r.OriginObservation.Query.SameIntervalSince, r.OriginObservation.Query.LastEpochStarted = 26, 26
		},
		"origin under a pg_temp": func(r *pgIntervalReceipt) {
			r.OriginObservation.Before.PGTemp, r.OriginObservation.After.PGTemp, r.Origin.PGTemp = true, true, true
		},
		"no placement after the command":   func(r *pgIntervalReceipt) { r.Observation.Before = nil },
		"no second placement":              func(r *pgIntervalReceipt) { r.Observation.After = nil },
		"placement moved during the query": func(r *pgIntervalReceipt) { r.Observation.After.Epoch = 29 },
		"the same epoch":                   func(r *pgIntervalReceipt) { r.Observation.Before.Epoch, r.Observation.After.Epoch = 25, 25 },
		"an older epoch":                   func(r *pgIntervalReceipt) { r.Observation.Before.Epoch, r.Observation.After.Epoch = 24, 24 },
		"still under the pg_temp":          func(r *pgIntervalReceipt) { r.Observation.Before.PGTemp, r.Observation.After.PGTemp = true, true },
		"acting of the primary alone": func(r *pgIntervalReceipt) {
			r.Observation.Before.Acting, r.Observation.After.Acting = []int32{3}, []int32{3}
		},
		"up differs from acting": func(r *pgIntervalReceipt) {
			r.Observation.Before.Up, r.Observation.After.Up = []int32{3, 2, 1}, []int32{3, 2, 1}
		},
		"both sets in another order": func(r *pgIntervalReceipt) {
			for _, p := range []*osdFixtureOracle{r.Observation.Before, r.Observation.After} {
				p.Up, p.Acting = []int32{3, 1, 2, 0}, []int32{3, 1, 2, 0}
			}
			r.Observation.Query.Up, r.Observation.Query.Acting = []int32{3, 1, 2, 0}, []int32{3, 1, 2, 0}
		},
		"another primary": func(r *pgIntervalReceipt) {
			for _, p := range []*osdFixtureOracle{r.Observation.Before, r.Observation.After} {
				p.PrimaryID, p.ID, p.Shard = 1, 1, 2
			}
			r.Observation.Query.Info.PGID, r.Observation.Query.Info.Shard = "3.7s2", 2
		},
		"another address": func(r *pgIntervalReceipt) {
			r.Observation.Before.Address, r.Observation.After.Address = "v2:192.0.2.7:6801/2", "v2:192.0.2.7:6801/2"
		},
		"target is not the primary":      func(r *pgIntervalReceipt) { r.Observation.Before.ID, r.Observation.After.ID = 2, 2 },
		"a replicated placement":         func(r *pgIntervalReceipt) { r.Observation.Before.PoolType, r.Observation.After.PoolType = 1, 1 },
		"no shard":                       func(r *pgIntervalReceipt) { r.Observation.Before.Shard, r.Observation.After.Shard = -1, -1 },
		"query refused":                  func(r *pgIntervalReceipt) { r.Observation.Code = -11 },
		"query failure recorded":         func(r *pgIntervalReceipt) { r.Observation.QueryFailure = "pg query returned -11" },
		"no query":                       func(r *pgIntervalReceipt) { r.Observation.Query = nil },
		"peering":                        func(r *pgIntervalReceipt) { r.Observation.Query.State = "peering" },
		"remapped":                       func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+clean+remapped" },
		"scrubbing":                      func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+clean+scrubbing" },
		"primary's acting differs":       func(r *pgIntervalReceipt) { r.Observation.Query.Acting = []int32{3, 2, 1} },
		"primary's up differs":           func(r *pgIntervalReceipt) { r.Observation.Query.Up = []int32{3, 2, 1} },
		"answered for another shard":     func(r *pgIntervalReceipt) { r.Observation.Query.Info.PGID = "3.7s2" },
		"answered with another shard ID": func(r *pgIntervalReceipt) { r.Observation.Query.Info.Shard = 2 },
		"the same interval": func(r *pgIntervalReceipt) {
			r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 24, 25
		},
		"an interval at the origin's epoch": func(r *pgIntervalReceipt) { r.Observation.Query.SameIntervalSince = 25 },
		"an interval after the placement": func(r *pgIntervalReceipt) {
			r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 29, 29
		},
		"no interval":                       func(r *pgIntervalReceipt) { r.Observation.Query.SameIntervalSince = 0 },
		"not started in its interval":       func(r *pgIntervalReceipt) { r.Observation.Query.LastEpochStarted = 25 },
		"primary behind the placement":      func(r *pgIntervalReceipt) { r.Observation.Query.Epoch = 27 },
		"origin's primary behind its epoch": func(r *pgIntervalReceipt) { r.OriginObservation.Query.Epoch = 24 },
	} {
		changed, _ := pgIntervalChange()
		edit(&changed)
		if err := checkPGInterval(changed, route); err == nil {
			t.Error("interval change accepted:", name)
		}
	}
	other := route
	other.PGID = "3.6"
	if err := checkPGInterval(receipt, other); err == nil {
		t.Error("interval change of another PG accepted")
	}
	// One observation after the command is enough.
	single, _ := pgIntervalChange()
	single.Observations = 1
	if err := checkPGInterval(single, route); err != nil {
		t.Error("interval change that settled at its first observation refused:", err)
	}
	// A placement that is unusable in itself is refused even when the
	// requests' placement and every record of the receipt agree on it.
	for name, edit := range map[string]func(*osdFixtureOracle){
		"under a pg_temp":                  func(p *osdFixtureOracle) { p.PGTemp = true },
		"up differs from acting":           func(p *osdFixtureOracle) { p.Up = []int32{3, 2, 1, 4} },
		"target is not the primary":        func(p *osdFixtureOracle) { p.ID = 2 },
		"replicated":                       func(p *osdFixtureOracle) { p.PoolType = 1 },
		"no shard":                         func(p *osdFixtureOracle) { p.Shard = -1 },
		"shard beyond the acting set":      func(p *osdFixtureOracle) { p.Shard = 4 },
		"primary is not on its shard":      func(p *osdFixtureOracle) { p.Shard = 2 },
		"primary is not in the acting set": func(p *osdFixtureOracle) { p.PrimaryID, p.ID = 5, 5 },
	} {
		changed, placement := pgIntervalChange()
		for _, record := range []*osdFixtureOracle{&placement, &changed.Origin, changed.OriginObservation.Before, changed.OriginObservation.After, changed.Observation.Before, changed.Observation.After} {
			edit(record)
		}
		for _, query := range []*pgIntervalQuery{changed.OriginObservation.Query, changed.Observation.Query} {
			query.Info.PGID, query.Info.Shard = "3.7s"+strconv.Itoa(int(placement.Shard)), int(placement.Shard)
		}
		if err := checkPGInterval(changed, placement); err == nil {
			t.Error("interval change on an unusable placement accepted:", name)
		}
		shown := pgIntervalReceipt{Action: "show", Observation: changed.Observation, Observations: 1, Settled: true}
		if err := checkPGIntervalShown(shown, placement); err == nil {
			t.Error("observation of an unusable placement accepted:", name)
		}
	}

	shown := func() pgIntervalReceipt {
		changed, _ := pgIntervalChange()
		return pgIntervalReceipt{Action: "show", Observation: changed.Observation, Observations: 1, Settled: true}
	}
	settled := route
	settled.Epoch = 28
	for _, placement := range []osdFixtureOracle{route, settled} {
		if err := checkPGIntervalShown(shown(), placement); err != nil {
			t.Errorf("clean observation at epoch 28 refused for the placement at epoch %d: %v", placement.Epoch, err)
		}
	}
	newer := route
	newer.Epoch = 29
	if err := checkPGIntervalShown(shown(), newer); err == nil {
		t.Error("observation older than the placement accepted")
	}
	for name, edit := range map[string]func(*pgIntervalReceipt){
		"a repeer receipt":      func(r *pgIntervalReceipt) { r.Action = "repeer" },
		"not settled":           func(r *pgIntervalReceipt) { r.Settled = false },
		"a recorded failure":    func(r *pgIntervalReceipt) { r.Failures = []string{"the PG has a pg_temp"} },
		"a command was sent":    func(r *pgIntervalReceipt) { r.CommandSent = true },
		"a command is recorded": func(r *pgIntervalReceipt) { r.Command = map[string]string{"prefix": "pg repeer", "pgid": "3.7"} },
		"under a pg_temp":       func(r *pgIntervalReceipt) { r.Observation.Before.PGTemp, r.Observation.After.PGTemp = true, true },
		"not clean":             func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+recovering" },
		"on another primary": func(r *pgIntervalReceipt) {
			for _, p := range []*osdFixtureOracle{r.Observation.Before, r.Observation.After} {
				p.PrimaryID, p.ID, p.Shard = 1, 1, 2
			}
			r.Observation.Query.Info.PGID, r.Observation.Query.Info.Shard = "3.7s2", 2
		},
		"no placement":    func(r *pgIntervalReceipt) { r.Observation.Before = nil },
		"placement moved": func(r *pgIntervalReceipt) { r.Observation.After.Epoch = 29 },
		"no query":        func(r *pgIntervalReceipt) { r.Observation.Query = nil },
		"acting of the primary": func(r *pgIntervalReceipt) {
			r.Observation.Before.Acting, r.Observation.After.Acting = []int32{3}, []int32{3}
		},
	} {
		r := shown()
		edit(&r)
		if err := checkPGIntervalShown(r, route); err == nil {
			t.Error("observation accepted:", name)
		}
	}
}
