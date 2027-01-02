package integration_test

import (
	"encoding/base64"
	"slices"
	"strings"
	"testing"
)

func TestPartialWritePlan(t *testing.T) {
	// Chunk 4096: stripe 0 is shard 0 [0,4096) and shard 1 [4096,8192).
	for name, c := range map[string]struct {
		k, m             int
		nonprimary       []int
		stripe, size     uint64
		offset, length   uint64
		written, skipped []int
	}{
		"inside shard 0's chunk":        {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 5, length: 13, written: []int{0, 2, 3}, skipped: []int{1}},
		"last byte of shard 0's chunk":  {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 4095, length: 1, written: []int{0, 2, 3}, skipped: []int{1}},
		"shard 0's chunk, next stripe":  {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 8192, length: 4096, written: []int{0, 2, 3}, skipped: []int{1}},
		"first byte of shard 1's chunk": {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 4096, length: 1, written: []int{0, 1, 2, 3}, skipped: nil},
		"shard 1's chunk, next stripe":  {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 12288, length: 4096, written: []int{0, 1, 2, 3}, skipped: nil},
		"across both chunks":            {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 4090, length: 13, written: []int{0, 1, 2, 3}, skipped: nil},
		"across a stripe boundary":      {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 8190, length: 4, written: []int{0, 1, 2, 3}, skipped: nil},
		"whole object":                  {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 0, length: 16384, written: []int{0, 1, 2, 3}, skipped: nil},
		"k=4 touching shard 2 only":     {k: 4, m: 2, nonprimary: []int{1, 2, 3}, stripe: 16384, size: 16384, offset: 8192, length: 4096, written: []int{0, 2, 4, 5}, skipped: []int{1, 3}},
		"k=4 touching shards 1 and 2":   {k: 4, m: 2, nonprimary: []int{1, 2, 3}, stripe: 16384, size: 16384, offset: 8191, length: 2, written: []int{0, 1, 2, 4, 5}, skipped: []int{3}},
		"k=2,m=1":                       {k: 2, m: 1, nonprimary: []int{1}, stripe: 8192, size: 8192, offset: 0, length: 1, written: []int{0, 2}, skipped: []int{1}},
		"k=3 inside shard 0's chunk":    {k: 3, m: 1, nonprimary: []int{1, 2}, stripe: 12288, size: 24576, offset: 5, length: 13, written: []int{0, 3}, skipped: []int{1, 2}},
		"k=3 shard 1's chunk only":      {k: 3, m: 1, nonprimary: []int{1, 2}, stripe: 12288, size: 24576, offset: 4101, length: 13, written: []int{0, 1, 3}, skipped: []int{2}},
		"k=4 inside shard 0's chunk":    {k: 4, m: 2, nonprimary: []int{1, 2, 3}, stripe: 16384, size: 32768, offset: 5, length: 13, written: []int{0, 4, 5}, skipped: []int{1, 2, 3}},
	} {
		written, skipped, err := partialWritePlan(c.k, c.m, c.nonprimary, c.stripe, c.size, c.offset, c.length)
		if err != nil || !slices.Equal(written, c.written) || !slices.Equal(skipped, c.skipped) {
			t.Errorf("%s: written %v skipped %v err %v", name, written, skipped, err)
		}
	}
	for name, c := range map[string]struct {
		k, m           int
		nonprimary     []int
		stripe, size   uint64
		offset, length uint64
	}{
		"no nonprimary shard":        {k: 2, m: 2, nonprimary: nil, stripe: 8192, size: 16384, offset: 5, length: 13},
		"another nonprimary shard":   {k: 2, m: 2, nonprimary: []int{2}, stripe: 8192, size: 16384, offset: 5, length: 13},
		"nonprimary shard 0":         {k: 2, m: 2, nonprimary: []int{0, 1}, stripe: 8192, size: 16384, offset: 5, length: 13},
		"k=4 with one nonprimary":    {k: 4, m: 2, nonprimary: []int{1}, stripe: 16384, size: 16384, offset: 5, length: 13},
		"empty overwrite":            {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 5, length: 0},
		"append":                     {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 16384, length: 1},
		"overwrite growing the size": {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 16380, length: 5},
		"offset overflow":            {k: 2, m: 2, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 1<<64 - 1, length: 2},
		"no stripe width":            {k: 2, m: 2, nonprimary: []int{1}, stripe: 0, size: 16384, offset: 5, length: 13},
		"stripe width not k chunks":  {k: 2, m: 2, nonprimary: []int{1}, stripe: 8191, size: 16384, offset: 5, length: 13},
		"one data shard":             {k: 1, m: 2, nonprimary: nil, stripe: 4096, size: 16384, offset: 5, length: 13},
		"no parity shard":            {k: 2, m: 0, nonprimary: []int{1}, stripe: 8192, size: 16384, offset: 5, length: 13},
		"more shards than the bound": {k: 6, m: 3, nonprimary: []int{1, 2, 3, 4, 5}, stripe: 24576, size: 24576, offset: 5, length: 13},
	} {
		if written, skipped, err := partialWritePlan(c.k, c.m, c.nonprimary, c.stripe, c.size, c.offset, c.length); err == nil || written != nil || skipped != nil {
			t.Errorf("plan accepted: %s: %v %v", name, written, skipped)
		}
	}
	for shard, role := range []string{"data", "nonprimary data", "parity", "parity"} {
		if got := erasureShardRole(shard, 2, []int{1}); got != role {
			t.Errorf("shard %d role %q, want %q", shard, got, role)
		}
	}
	if got := erasureShardRole(1, 2, nil); got != "data" {
		t.Error("a data shard of a pool without nonprimary shards:", got)
	}
	if width, err := nativeStripeWidth([]byte(`{"pools":[{"pool":3,"stripe_width":4096},{"pool":4,"stripe_width":8192}]}`), 4); err != nil || width != 8192 {
		t.Error("stripe width of pool 4:", width, err)
	}
	for name, dump := range map[string]string{
		"another pool":   `{"pools":[{"pool":3,"stripe_width":8192}]}`,
		"replicated":     `{"pools":[{"pool":4,"stripe_width":0}]}`,
		"no stripe":      `{"pools":[{"pool":4}]}`,
		"over the bound": `{"pools":[{"pool":4,"stripe_width":4194305}]}`,
		"not JSON":       `{"pools":[`,
	} {
		if width, err := nativeStripeWidth([]byte(dump), 4); err == nil || width != 0 {
			t.Error("stripe width accepted:", name, width)
		}
	}
}

func TestPartialWriteShardObservation(t *testing.T) {
	want := partialWriteWant{object: "4:53c99ff5:::obj:head", full: "28'3", patch: "28'4", shards: 4, written: []int{0, 2, 3}}
	if !slices.Equal(want.skipped(), []int{1}) {
		t.Fatal("left-out shards", want.skipped())
	}
	// The three observations a shard may show.
	for name, c := range map[string]struct {
		held, recorded bool
		want           partialWriteShardHistory
		text           string
	}{
		"not held":          {held: false, recorded: false, want: partialWriteShardHistory{}, text: "overwrite entry not held, log ends at the full write"},
		"held":              {held: true, recorded: false, want: partialWriteShardHistory{Patch: true}, text: "overwrite entry held, no partial-write record"},
		"held and recorded": {held: true, recorded: true, want: partialWriteShardHistory{Patch: true, Recorded: true}, text: "overwrite entry held, partial-write record present"},
	} {
		shard, full, patch := partialWriteShard(c.held, c.recorded)
		got, err := partialWriteShardObservation(shard, full, patch, want)
		if err != nil || got != c.want || got.String() != c.text {
			t.Errorf("%s: %+v %q %v", name, got, got, err)
		}
	}
	// An overwrite that names every shard is dumped with the empty set.
	every := partialWriteWant{object: want.object, full: "28'3", patch: "28'4", shards: 4, written: []int{0, 1, 2, 3}}
	shard, full, patch := partialWriteShard(true, false)
	shard.Entries[3].WrittenShards = []int{}
	if got, err := partialWriteShardObservation(shard, full, patch, every); err != nil || !got.Patch || got.Recorded {
		t.Error("an overwrite naming every shard:", got, err)
	}
	if got, err := partialWriteShardObservation(shard, full, patch, want); err == nil || got.Patch {
		t.Error("an entry naming every shard accepted for a three-shard plan")
	}
	failed, one := -5, 1
	type edit func(*shardHistoryShard, *[]pgHistoryLocation, *[]pgHistoryLocation)
	// Everything else contradicts the two acknowledged writes and is never
	// reported as an entry that is merely not held.
	for name, c := range map[string]struct {
		held, recorded bool
		edit           edit
	}{
		"full write missing":                {held: false, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { *f = nil }},
		"full write twice":                  {held: false, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { *f = append(*f, (*f)[0]) }},
		"full write only a duplicate":       {held: false, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { (*f)[0].Tier = "dups" }},
		"full write as an extra request ID": {held: false, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { (*f)[0].ExtraIndex = &one }},
		"full write failed":                 {held: false, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { (*f)[0].ReturnCode = &failed }},
		"full write without a return code":  {held: false, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { (*f)[0].ReturnCode = nil }},
		"full write is a delete":            {held: false, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { (*f)[0].Op = "delete" }},
		"full write on another object":      {held: false, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { (*f)[0].Object = "4:53c99ff5:::other:head" }},
		"full write at another version":     {held: false, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { (*f)[0].Version = "28'2" }},
		"full write names three shards":     {held: false, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Entries[2].WrittenShards = []int{0, 2, 3} }},
		"full write beyond the entry list":  {held: false, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Entries = s.Entries[:2] }},
		"entry list at another version":     {held: false, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Entries[2].Version = "28'2" }},
		"not held, log ends later":          {held: false, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Head = "28'4" }},
		"not held, log ends earlier":        {held: false, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Head = "28'2" }},
		"not held, another entry follows": {held: false, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) {
			s.Entries = append(s.Entries, shardLogEntry{Version: "28'5"})
		}},
		"not held, but a record is": {held: false, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) {
			s.PartialWrites = []shardPartialWrite{{Shard: 1, From: "28'3", To: "28'4"}}
		}},
		"overwrite twice":                 {held: true, recorded: false, edit: func(_ *shardHistoryShard, _, p *[]pgHistoryLocation) { *p = append(*p, (*p)[0]) }},
		"overwrite only a duplicate":      {held: true, recorded: false, edit: func(_ *shardHistoryShard, _, p *[]pgHistoryLocation) { (*p)[0].Tier = "dups" }},
		"overwrite failed":                {held: true, recorded: false, edit: func(_ *shardHistoryShard, _, p *[]pgHistoryLocation) { (*p)[0].ReturnCode = &failed }},
		"overwrite on another object":     {held: true, recorded: false, edit: func(_ *shardHistoryShard, _, p *[]pgHistoryLocation) { (*p)[0].Object = "4:53c99ff5:::other:head" }},
		"overwrite at another version":    {held: true, recorded: false, edit: func(_ *shardHistoryShard, _, p *[]pgHistoryLocation) { (*p)[0].Version = "28'5" }},
		"overwrite before the full write": {held: true, recorded: false, edit: func(_ *shardHistoryShard, _, p *[]pgHistoryLocation) { (*p)[0].Index = 1 }},
		"overwrite not directly after":    {held: true, recorded: false, edit: func(_ *shardHistoryShard, f, _ *[]pgHistoryLocation) { (*f)[0].Index = 1 }},
		"another entry before the overwrite": {held: true, recorded: false, edit: func(s *shardHistoryShard, _, p *[]pgHistoryLocation) {
			s.Entries = []shardLogEntry{s.Entries[0], s.Entries[1], s.Entries[2], s.Entries[2], s.Entries[3]}
			(*p)[0].Index = 4
		}},
		"overwrite is not the last entry": {held: true, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) {
			s.Entries = append(s.Entries, shardLogEntry{Version: "28'5"})
		}},
		"log ends later":                  {held: true, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Head = "28'5" }},
		"entry list at another version 2": {held: true, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Entries[3].Version = "28'5" }},
		"overwrite names every shard":     {held: true, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Entries[3].WrittenShards = []int{} }},
		"overwrite names the left-out shard": {held: true, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) {
			s.Entries[3].WrittenShards = []int{0, 1, 2, 3}
		}},
		"overwrite names another set":  {held: true, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Entries[3].WrittenShards = []int{0, 1, 3} }},
		"overwrite names fewer shards": {held: true, recorded: false, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.Entries[3].WrittenShards = []int{0, 2} }},
		"record for another shard":     {held: true, recorded: true, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.PartialWrites[0].Shard = 2 }},
		"record from another version":  {held: true, recorded: true, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.PartialWrites[0].From = "28'2" }},
		"record to another version":    {held: true, recorded: true, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.PartialWrites[0].To = "28'5" }},
		"record of an empty range":     {held: true, recorded: true, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) { s.PartialWrites[0].From = "28'4" }},
		"a second record": {held: true, recorded: true, edit: func(s *shardHistoryShard, _, _ *[]pgHistoryLocation) {
			s.PartialWrites = append(s.PartialWrites, shardPartialWrite{Shard: 3, From: "28'3", To: "28'4"})
		}},
	} {
		shard, full, patch := partialWriteShard(c.held, c.recorded)
		c.edit(&shard, &full, &patch)
		if got, err := partialWriteShardObservation(shard, full, patch, want); err == nil || got != (partialWriteShardHistory{}) {
			t.Errorf("contradictory shard history classified as %q: %s", got, name)
		}
	}
}

func TestCheckShardDumps(t *testing.T) {
	for _, c := range [][2]bool{{false, false}, {true, false}, {true, true}} {
		shard, _, _ := partialWriteShard(c[0], c[1])
		if err := checkShardDumps(shard); err != nil {
			t.Errorf("consistent receipt (held %t, recorded %t) refused: %v", c[0], c[1], err)
		}
	}
	const (
		log  = `{"pg_log_t":{"head":"28'4","tail":"0'0","log":[{"version":"28'1","written_shards":"{}"},{"version":"28'2","written_shards":"{}"},{"version":"28'3","written_shards":"{}"},{"version":"28'4","written_shards":"{0,2,3}"}]}}`
		info = `{"pgid":"4.2s1","shard":"1","last_update":"28'4","last_complete":"28'4","partial_writes_last_complete":[{"id":1,"from":"28'3","to":"28'4"}]}`
	)
	for name, edit := range map[string]func(*shardHistoryShard){
		"info is not base64":             func(s *shardHistoryShard) { s.InfoRaw += "%" },
		"info is empty":                  func(s *shardHistoryShard) { setShardDumps(s, log, "") },
		"info length differs":            func(s *shardHistoryShard) { s.InfoBytes++ },
		"info digest differs":            func(s *shardHistoryShard) { s.InfoSHA256 = strings.Repeat("0", 64) },
		"info over its bound":            func(s *shardHistoryShard) { s.LimitBytes = s.InfoBytes - 1 },
		"info replaced after the digest": func(s *shardHistoryShard) { s.InfoRaw = base64.StdEncoding.EncodeToString([]byte(info + " ")) },
		"info is not JSON":               func(s *shardHistoryShard) { setShardDumps(s, log, info[:len(info)-1]) },
		"info of another shard":          func(s *shardHistoryShard) { setShardDumps(s, log, strings.Replace(info, "4.2s1", "4.2s0", 1)) },
		"info names another shard": func(s *shardHistoryShard) {
			setShardDumps(s, log, strings.Replace(info, `"shard":"1"`, `"shard":"0"`, 1))
		},
		"info names no shard":            func(s *shardHistoryShard) { setShardDumps(s, log, strings.Replace(info, `"shard":"1",`, "", 1)) },
		"receipt names another shard":    func(s *shardHistoryShard) { zero := 0; s.Shard = &zero },
		"receipt names no shard":         func(s *shardHistoryShard) { s.Shard = nil },
		"capture selected another index": func(s *shardHistoryShard) { s.Index = 2 },
		"parser missed a record":         func(s *shardHistoryShard) { s.PartialWrites = nil },
		"parser invented a record":       func(s *shardHistoryShard) { s.PartialWrites = append(s.PartialWrites, s.PartialWrites[0]) },
		"record shard differs":           func(s *shardHistoryShard) { s.PartialWrites[0].Shard = 2 },
		"record start differs":           func(s *shardHistoryShard) { s.PartialWrites[0].From = "28'2" },
		"record end differs":             func(s *shardHistoryShard) { s.PartialWrites[0].To = "28'5" },
		"dump record without a shard":    func(s *shardHistoryShard) { setShardDumps(s, log, strings.Replace(info, `"id":1,`, "", 1)) },
		"log is not base64":              func(s *shardHistoryShard) { s.Raw += "%" },
		"log is not JSON":                func(s *shardHistoryShard) { setShardDumps(s, log[:len(log)-1], info) },
		"parser missed an entry":         func(s *shardHistoryShard) { s.Entries = s.Entries[:3] },
		"parser invented an entry":       func(s *shardHistoryShard) { s.Entries = append(s.Entries, s.Entries[3]) },
		"entry count differs":            func(s *shardHistoryShard) { s.LogEntries = 3 },
		"entry version differs":          func(s *shardHistoryShard) { s.Entries[3].Version = "28'5" },
		"parser dropped a named shard":   func(s *shardHistoryShard) { s.Entries[3].WrittenShards = []int{0, 2} },
		"parser read every shard":        func(s *shardHistoryShard) { s.Entries[3].WrittenShards = nil },
		"parser invented a named shard":  func(s *shardHistoryShard) { s.Entries[2].WrittenShards = []int{0} },
		"dump entry without written_shards": func(s *shardHistoryShard) {
			setShardDumps(s, strings.Replace(log, `,"written_shards":"{0,2,3}"`, "", 1), info)
		},
		"dump holds one entry more": func(s *shardHistoryShard) {
			setShardDumps(s, strings.Replace(log, "]}}", `,{"version":"28'5","written_shards":"{}"}]}}`, 1), info)
		},
		"dump holds one entry less": func(s *shardHistoryShard) {
			setShardDumps(s, strings.Replace(log, `,{"version":"28'4","written_shards":"{0,2,3}"}`, "", 1), info)
		},
		"dump entry in another order": func(s *shardHistoryShard) { setShardDumps(s, strings.Replace(log, "{0,2,3}", "{2,0,3}", 1), info) },
		// The bounds, read from the dumps themselves.
		"info at another last_update": func(s *shardHistoryShard) {
			setShardDumps(s, log, strings.Replace(info, `"last_update":"28'4"`, `"last_update":"28'5"`, 1))
		},
		"info at another last_complete": func(s *shardHistoryShard) {
			setShardDumps(s, log, strings.Replace(info, `"last_complete":"28'4"`, `"last_complete":"28'3"`, 1))
		},
		"info without last_update": func(s *shardHistoryShard) {
			setShardDumps(s, log, strings.Replace(info, `"last_update":"28'4",`, "", 1))
		},
		"receipt at another update":   func(s *shardHistoryShard) { s.LastUpdate = "28'3" },
		"receipt at another complete": func(s *shardHistoryShard) { s.LastComplete = "28'3" },
		"dump at another head": func(s *shardHistoryShard) {
			setShardDumps(s, strings.Replace(log, `"head":"28'4"`, `"head":"28'5"`, 1), info)
		},
		"dump without a head": func(s *shardHistoryShard) { setShardDumps(s, strings.Replace(log, `"head":"28'4",`, "", 1), info) },
		"dump at another tail": func(s *shardHistoryShard) {
			setShardDumps(s, strings.Replace(log, `"tail":"0'0"`, `"tail":"28'1"`, 1), info)
		},
		"receipt at another head":       func(s *shardHistoryShard) { s.Head = "28'5" },
		"receipt at another tail":       func(s *shardHistoryShard) { s.Tail = "28'1" },
		"receipt at another last entry": func(s *shardHistoryShard) { s.LastEntry = "28'3" },
		"receipt without a last entry":  func(s *shardHistoryShard) { s.LastEntry = "" },
		"head past entries claimed":     func(s *shardHistoryShard) { s.HeadPastEntries = true },
	} {
		shard, _, _ := partialWriteShard(true, true)
		edit(&shard)
		if err := checkShardDumps(shard); err == nil {
			t.Error("shard dumps accepted:", name)
		}
	}
	// A head newer than the last entry: accepted only as reported, with
	// this shard's own record from the last entry or earlier to the head.
	if err := checkShardDumps(advancedShard()); err != nil {
		t.Error("advanced nonprimary shard refused:", err)
	}
	earlier := advancedShard()
	earlier.PartialWrites[0].From = "28'2"
	setShardDumps(&earlier, advancedShardLog, strings.Replace(advancedShardInfo, `"from":"28'3"`, `"from":"28'2"`, 1))
	if err := checkShardDumps(earlier); err != nil {
		t.Error("advanced shard with a range from an earlier version refused:", err)
	}
	record := func(from, to string) func(*shardHistoryShard) {
		return func(s *shardHistoryShard) {
			s.PartialWrites[0].From, s.PartialWrites[0].To = from, to
			setShardDumps(s, advancedShardLog, strings.Replace(advancedShardInfo, `"from":"28'3","to":"28'4"`, `"from":"`+from+`","to":"`+to+`"`, 1))
		}
	}
	for name, edit := range map[string]func(*shardHistoryShard){
		"not reported as past the entries": func(s *shardHistoryShard) { s.HeadPastEntries = false },
		"receipt's last entry is the head": func(s *shardHistoryShard) { s.LastEntry = "28'4" },
		"no record": func(s *shardHistoryShard) {
			s.PartialWrites = nil
			setShardDumps(s, advancedShardLog, strings.Replace(advancedShardInfo, `{"id":1,"from":"28'3","to":"28'4"}`, "", 1))
		},
		"record of another shard only": func(s *shardHistoryShard) {
			s.PartialWrites[0].Shard = 2
			setShardDumps(s, advancedShardLog, strings.Replace(advancedShardInfo, `"id":1`, `"id":2`, 1))
		},
		"record ends before the head":           record("28'2", "28'3"),
		"record ends after the head":            record("28'3", "28'5"),
		"record ends in a later epoch":          record("28'3", "29'4"),
		"record starts after the last entry":    record("28'4", "28'4"),
		"record starts in a later epoch":        record("29'1", "28'4"),
		"record start unparsable":               record("28.3", "28'4"),
		"record start without a version":        record("28'", "28'4"),
		"record start with a negative version":  record("28'-1", "28'4"),
		"record start beyond the epoch's range": record("4294967296'1", "28'4"),
		"log without an entry": func(s *shardHistoryShard) {
			s.Entries, s.LogEntries, s.LastEntry = nil, 0, "0'0"
			s.PartialWrites[0].From = "0'0"
			setShardDumps(s, `{"pg_log_t":{"head":"28'4","tail":"0'0","log":[]}}`, strings.Replace(advancedShardInfo, `"from":"28'3"`, `"from":"0'0"`, 1))
		},
	} {
		shard := advancedShard()
		edit(&shard)
		if err := checkShardDumps(shard); err == nil {
			t.Error("advanced shard dumps accepted:", name)
		}
	}
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{a: "28'3", b: "28'3", want: true}, {a: "28'2", b: "28'3", want: true}, {a: "27'9", b: "28'3", want: true}, {a: "0'0", b: "28'3", want: true},
		{a: "28'4", b: "28'3", want: false}, {a: "29'1", b: "28'3", want: false}, {a: "", b: "28'3", want: false}, {a: "28'3", b: "", want: false}, {a: "28", b: "28'3", want: false},
		{a: "x'1", b: "28'3", want: false}, {a: "28'x", b: "28'3", want: false}, {a: "28'3", b: "28'3'1", want: false}, {a: "-1'3", b: "28'3", want: false},
	} {
		if got := versionAtOrBefore(c.a, c.b); got != c.want {
			t.Errorf("versionAtOrBefore(%q, %q) = %t", c.a, c.b, got)
		}
	}
}
