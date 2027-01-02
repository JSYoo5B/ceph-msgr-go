package integration_test

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestCopyFromShardObservation(t *testing.T) {
	zero, one, seven := 0, 1, uint64(7)
	want := copyFromHistoryWant{op: "modify", object: "4:53c99ff5:::dst:head", version: "28'3", sourceUserVersion: 7}
	entry := pgHistoryLocation{Tier: "log", Index: 2, Version: "28'3", Op: "modify", Object: want.object, ReturnCode: &zero}
	extra := pgHistoryLocation{Tier: "extra_reqids", Index: 2, ExtraIndex: &zero, Version: "28'3", Op: "modify", Object: want.object, UserVersion: &seven}
	list := func(l ...pgHistoryLocation) []pgHistoryLocation { return l }
	// The three observations a shard may show.
	for name, c := range map[string]struct {
		copyKey, sourceKey []pgHistoryLocation
		want               copyFromShardHistory
		text               string
	}{
		"parent and extra": {copyKey: list(entry), sourceKey: list(extra), want: copyFromShardHistory{Parent: true, Extra: true}, text: "parent entry present, extra request ID present"},
		"parent only":      {copyKey: list(entry), sourceKey: nil, want: copyFromShardHistory{Parent: true}, text: "parent entry present, extra request ID missing"},
		"no parent":        {copyKey: nil, sourceKey: nil, want: copyFromShardHistory{}, text: "parent entry missing"},
	} {
		got, err := copyFromShardObservation(c.copyKey, c.sourceKey, want)
		if err != nil || got != c.want || got.String() != c.text {
			t.Errorf("%s: %+v %q %v", name, got, got, err)
		}
	}
	change := func(l pgHistoryLocation, edit func(*pgHistoryLocation)) []pgHistoryLocation {
		edit(&l)
		return []pgHistoryLocation{l}
	}
	six, failed := uint64(6), -5
	// Everything else contradicts one acknowledged copy and is never
	// reported as a missing parent or a missing extra request ID.
	for name, c := range map[string]struct {
		copyKey, sourceKey []pgHistoryLocation
	}{
		"source without the parent":    {copyKey: nil, sourceKey: list(extra)},
		"source as a lone duplicate":   {copyKey: nil, sourceKey: change(extra, func(l *pgHistoryLocation) { l.Tier, l.ExtraIndex, l.UserVersion = "dups", nil, nil })},
		"parent twice":                 {copyKey: list(entry, entry), sourceKey: list(extra)},
		"parent twice, no source":      {copyKey: list(entry, entry), sourceKey: nil},
		"parent only a duplicate":      {copyKey: change(entry, func(l *pgHistoryLocation) { l.Tier, l.Op, l.Object, l.ReturnCode = "dups", "", "", nil }), sourceKey: nil},
		"parent is an extra":           {copyKey: list(extra), sourceKey: nil},
		"parent in the duplicate tier": {copyKey: change(entry, func(l *pgHistoryLocation) { l.Tier = "dups" }), sourceKey: nil},
		"parent with an extra index":   {copyKey: change(entry, func(l *pgHistoryLocation) { l.ExtraIndex = &zero }), sourceKey: nil},
		"parent failed":                {copyKey: change(entry, func(l *pgHistoryLocation) { l.ReturnCode = &failed }), sourceKey: nil},
		"parent without a return code": {copyKey: change(entry, func(l *pgHistoryLocation) { l.ReturnCode = nil }), sourceKey: nil},
		"parent is a delete":           {copyKey: change(entry, func(l *pgHistoryLocation) { l.Op = "delete" }), sourceKey: nil},
		"parent is a replace":          {copyKey: change(entry, func(l *pgHistoryLocation) { l.Op = "replace" }), sourceKey: nil},
		"parent on another object":     {copyKey: change(entry, func(l *pgHistoryLocation) { l.Object = "4:53c99ff5:::other:head" }), sourceKey: nil},
		"parent at another version":    {copyKey: change(entry, func(l *pgHistoryLocation) { l.Version = "28'4" }), sourceKey: nil},
		"source twice":                 {copyKey: list(entry), sourceKey: list(extra, extra)},
		"source as its own entry":      {copyKey: list(entry), sourceKey: change(entry, func(l *pgHistoryLocation) { l.Index, l.Version = 3, "28'4" })},
		"source only a duplicate":      {copyKey: list(entry), sourceKey: change(extra, func(l *pgHistoryLocation) { l.Tier, l.ExtraIndex, l.UserVersion = "dups", nil, nil })},
		"source on another entry":      {copyKey: list(entry), sourceKey: change(extra, func(l *pgHistoryLocation) { l.Index, l.Version = 1, "28'2" })},
		"source not the first extra":   {copyKey: list(entry), sourceKey: change(extra, func(l *pgHistoryLocation) { l.ExtraIndex = &one })},
		"other source user version":    {copyKey: list(entry), sourceKey: change(extra, func(l *pgHistoryLocation) { l.UserVersion = &six })},
		"source user version missing":  {copyKey: list(entry), sourceKey: change(extra, func(l *pgHistoryLocation) { l.UserVersion = nil })},
	} {
		if got, err := copyFromShardObservation(c.copyKey, c.sourceKey, want); err == nil || got != (copyFromShardHistory{}) {
			t.Errorf("contradictory shard history classified as %q: %s", got, name)
		}
	}
	// A copy that replaced its destination on Umbrella.
	want.op = "replace"
	if _, err := copyFromShardObservation(list(entry), nil, want); err == nil {
		t.Error("a modify accepted for a replaced destination")
	}
	entry.Op, extra.Op = "replace", "replace"
	if got, err := copyFromShardObservation(list(entry), list(extra), want); err != nil || !got.Extra {
		t.Error("a replaced destination refused:", got, err)
	}
}

func TestCheckShardHistory(t *testing.T) {
	route := osdFixtureOracle{Up: []int32{1, 3, 2, 0}, Acting: []int32{1, 3, 2, 0}, ID: 1, PrimaryID: 1, Shard: 0, Epoch: 28, PGID: "4.2", Address: "v2:192.0.2.11:6800/1"}
	targets := []pgHistoryTarget{{Type: "client", Num: 4722, Inc: 9, TID: 2}, {Type: "client", Num: 4722, Inc: 7, TID: 1}, {Type: "client", Num: 4722, Inc: 7, TID: 2}}
	// Synthetic dump text; no daemon produced it. Only the quoted identities
	// matter to the independent count.
	raw := []byte(`{"pg_log_t":{"log":[{"reqid":"client.4722.9:2","extra_reqids":[{"reqid":"client.4722.7:1","user_version":"1"}]}],"dups":[]}}`)
	digest := sha256.Sum256(raw)
	zero := 0
	build := func() shardHistorySnapshot {
		s := shardHistorySnapshot{Complete: true, Before: route, After: route, PGID: route.PGID, Acting: slices.Clone(route.Acting), AllActingShards: true}
		s.Before.Up, s.Before.Acting = slices.Clone(route.Up), slices.Clone(route.Acting)
		s.After.Up, s.After.Acting = slices.Clone(route.Up), slices.Clone(route.Acting)
		for i, osdID := range route.Acting {
			shard := shardHistoryShard{Index: i, OSD: osdID, SPG: "4.2s" + strconv.Itoa(i), Whoami: strconv.Itoa(int(osdID)), Complete: true,
				Bytes: len(raw), LimitBytes: 64 << 10, SHA256: hex.EncodeToString(digest[:]), Raw: base64.StdEncoding.EncodeToString(raw),
				Head: "28'3", Tail: "0'0", LastUpdate: "28'3", LastComplete: "28'3", LastEntry: "28'3", LogEntries: 1, ExtraReqidEntries: 1}
			for j, target := range targets {
				var locations []pgHistoryLocation
				if j == 0 {
					locations = []pgHistoryLocation{{Tier: "log", Version: "28'3", Op: "modify", ReturnCode: &zero}}
				}
				if j == 1 {
					locations = []pgHistoryLocation{{Tier: "extra_reqids", ExtraIndex: &zero, Version: "28'3", Op: "modify"}}
				}
				shard.Targets = append(shard.Targets, struct {
					Reqid     string              `json:"reqid"`
					Locations []pgHistoryLocation `json:"locations"`
				}{Reqid: target.String(), Locations: locations})
			}
			s.Shards = append(s.Shards, shard)
		}
		return s
	}
	if err := checkShardHistory(build(), route, targets, nil); err != nil {
		t.Fatal("complete attributed receipt refused:", err)
	}
	newer := build()
	newer.Before.Epoch, newer.After.Epoch = 29, 29
	if err := checkShardHistory(newer, route, targets, nil); err != nil {
		t.Fatal("identical brackets at a newer epoch refused:", err)
	}
	// A head newer than the last entry is accepted only on a shard the
	// caller lists, and only when the oracle admitted exactly those shards.
	advance := func(s *shardHistorySnapshot, shard int) {
		s.Shards[shard].Head, s.Shards[shard].LastUpdate, s.Shards[shard].LastComplete, s.Shards[shard].HeadPastEntries = "28'4", "28'4", "28'4", true
	}
	for name, c := range map[string]struct {
		nonprimary, past []int
		shard            int
		accepted         bool
	}{
		"the admitted nonprimary shard":       {nonprimary: []int{1}, past: []int{1}, shard: 1, accepted: true},
		"no shard admitted":                   {nonprimary: []int{1}, past: nil, shard: 1, accepted: false},
		"an empty admission":                  {nonprimary: []int{1}, past: []int{}, shard: 1, accepted: false},
		"another shard admitted":              {nonprimary: []int{2}, past: []int{2}, shard: 1, accepted: false},
		"the primary's shard":                 {nonprimary: []int{1}, past: []int{1}, shard: 0, accepted: false},
		"a parity shard":                      {nonprimary: []int{1}, past: []int{1}, shard: 3, accepted: false},
		"the oracle admitted no shard":        {nonprimary: nil, past: []int{1}, shard: 1, accepted: false},
		"the oracle admitted another shard":   {nonprimary: []int{2}, past: []int{1}, shard: 1, accepted: false},
		"the oracle admitted one shard more":  {nonprimary: []int{1, 2}, past: []int{1}, shard: 1, accepted: false},
		"the caller admitted one shard more":  {nonprimary: []int{1}, past: []int{1, 2}, shard: 1, accepted: false},
		"the oracle's set in another order":   {nonprimary: []int{2, 1}, past: []int{1, 2}, shard: 1, accepted: false},
		"both admit two shards, in one order": {nonprimary: []int{1, 2}, past: []int{1, 2}, shard: 2, accepted: true},
	} {
		s := build()
		s.NonprimaryShards = c.nonprimary
		advance(&s, c.shard)
		if err := checkShardHistory(s, route, targets, c.past); (err == nil) != c.accepted {
			t.Errorf("a head past the last entry on shard %d, %s: %v", c.shard, name, err)
		}
	}
	// With an admission, an ordinary receipt needs the same nonprimary set.
	ordinary := build()
	ordinary.NonprimaryShards = []int{1}
	if err := checkShardHistory(ordinary, route, targets, []int{1}); err != nil {
		t.Error("ordinary receipt with an admitted shard refused:", err)
	}
	if err := checkShardHistory(build(), route, targets, []int{1}); err == nil {
		t.Error("receipt without the oracle's nonprimary shards accepted for an admission")
	}
	for name, edit := range map[string]func(*shardHistorySnapshot){
		"incomplete receipt":             func(s *shardHistorySnapshot) { s.Complete = false },
		"recorded failure":               func(s *shardHistorySnapshot) { s.Failures = []string{"shard 1 (osd.3): offline log exited 1"} },
		"not every acting shard":         func(s *shardHistorySnapshot) { s.AllActingShards = false },
		"absence claimed":                func(s *shardHistorySnapshot) { s.AbsenceEstablished = true },
		"epoch moved during the capture": func(s *shardHistorySnapshot) { s.After.Epoch++ },
		"acting order moved": func(s *shardHistorySnapshot) {
			s.After.Acting[1], s.After.Acting[2] = s.After.Acting[2], s.After.Acting[1]
		},
		"up set moved":                     func(s *shardHistorySnapshot) { s.After.Up[3] = 4 },
		"address changed":                  func(s *shardHistorySnapshot) { s.After.Address = "v2:192.0.2.11:6801/2" },
		"pg_temp appeared":                 func(s *shardHistorySnapshot) { s.After.PGTemp = true },
		"both brackets on another primary": func(s *shardHistorySnapshot) { s.Before.PrimaryID, s.After.PrimaryID = 3, 3 },
		"both brackets on another target":  func(s *shardHistorySnapshot) { s.Before.ID, s.After.ID = 3, 3 },
		"both brackets with another up set": func(s *shardHistorySnapshot) {
			s.Before.Up, s.After.Up = []int32{1, 3, 2, 4}, []int32{1, 3, 2, 4}
		},
		"both brackets under a pg_temp": func(s *shardHistorySnapshot) { s.Before.PGTemp, s.After.PGTemp = true, true },
		"both brackets in another order": func(s *shardHistorySnapshot) {
			s.Before.Acting, s.After.Acting = []int32{3, 1, 2, 0}, []int32{3, 1, 2, 0}
		},
		"both brackets at another address": func(s *shardHistorySnapshot) {
			s.Before.Address, s.After.Address = "v2:192.0.2.9:6800/1", "v2:192.0.2.9:6800/1"
		},
		"both brackets on another shard":  func(s *shardHistorySnapshot) { s.Before.Shard, s.After.Shard = 2, 2 },
		"both brackets in another PG":     func(s *shardHistorySnapshot) { s.Before.PGID, s.After.PGID = "4.3", "4.3" },
		"both brackets at an older epoch": func(s *shardHistorySnapshot) { s.Before.Epoch, s.After.Epoch = 27, 27 },
		"receipt for another PG":          func(s *shardHistorySnapshot) { s.PGID = "4.3" },
		"receipt acting reordered":        func(s *shardHistorySnapshot) { s.Acting[0], s.Acting[3] = s.Acting[3], s.Acting[0] },
		"a shard is missing":              func(s *shardHistorySnapshot) { s.Shards = s.Shards[:3] },
		"a shard is repeated":             func(s *shardHistorySnapshot) { s.Shards = append(s.Shards, s.Shards[3]) },
		"shard incomplete":                func(s *shardHistorySnapshot) { s.Shards[2].Complete = false },
		"shard failure":                   func(s *shardHistorySnapshot) { s.Shards[2].Failures = []string{"the OSD was not resumed"} },
		"shards swapped":                  func(s *shardHistorySnapshot) { s.Shards[1], s.Shards[2] = s.Shards[2], s.Shards[1] },
		"wrong index":                     func(s *shardHistorySnapshot) { s.Shards[1].Index = 2 },
		"wrong OSD":                       func(s *shardHistorySnapshot) { s.Shards[1].OSD = 2 },
		"wrong shard collection":          func(s *shardHistorySnapshot) { s.Shards[1].SPG = "4.2s0" },
		"collection of another PG":        func(s *shardHistorySnapshot) { s.Shards[1].SPG = "4.3s1" },
		"another store's whoami":          func(s *shardHistorySnapshot) { s.Shards[1].Whoami = "1" },
		"no whoami":                       func(s *shardHistorySnapshot) { s.Shards[1].Whoami = "" },
		"missing set not empty":           func(s *shardHistorySnapshot) { s.Shards[3].MissingEntries = 1 },
		"log behind the info":             func(s *shardHistorySnapshot) { s.Shards[3].LastUpdate = "28'4" },
		"last_complete behind":            func(s *shardHistorySnapshot) { s.Shards[3].LastComplete = "28'2" },
		"no last entry":                   func(s *shardHistorySnapshot) { s.Shards[3].LastEntry = "" },
		"last entry behind the head":      func(s *shardHistorySnapshot) { s.Shards[3].LastEntry = "28'2" },
		"head past entries at the head":   func(s *shardHistorySnapshot) { s.Shards[3].HeadPastEntries = true },
		"head past entries, not admitted": func(s *shardHistorySnapshot) { s.Shards[1].LastEntry, s.Shards[1].HeadPastEntries = "28'2", true },
		"no head": func(s *shardHistorySnapshot) {
			s.Shards[3].Head, s.Shards[3].LastUpdate, s.Shards[3].LastComplete = "", "", ""
		},
		// The decoder still returns every byte before the stray character.
		"raw is not base64": func(s *shardHistorySnapshot) { s.Shards[0].Raw += "%" },
		"raw is empty": func(s *shardHistorySnapshot) {
			empty := sha256.Sum256(nil)
			s.Shards[0].Raw, s.Shards[0].Bytes, s.Shards[0].SHA256 = "", 0, hex.EncodeToString(empty[:])
			for j := range s.Shards[0].Targets {
				s.Shards[0].Targets[j].Locations = nil
			}
		},
		"raw length differs":  func(s *shardHistorySnapshot) { s.Shards[0].Bytes++ },
		"raw digest differs":  func(s *shardHistorySnapshot) { s.Shards[0].SHA256 = strings.Repeat("0", 64) },
		"raw over its bound":  func(s *shardHistorySnapshot) { s.Shards[0].LimitBytes = len(raw) - 1 },
		"a target is missing": func(s *shardHistorySnapshot) { s.Shards[0].Targets = s.Shards[0].Targets[:2] },
		"an unrequested target": func(s *shardHistorySnapshot) {
			s.Shards[0].Targets = append(s.Shards[0].Targets, s.Shards[0].Targets[2])
		},
		"targets reordered": func(s *shardHistorySnapshot) {
			s.Shards[0].Targets[0], s.Shards[0].Targets[1] = s.Shards[0].Targets[1], s.Shards[0].Targets[0]
		},
		"parser missed a position":   func(s *shardHistorySnapshot) { s.Shards[0].Targets[1].Locations = nil },
		"parser invented a position": func(s *shardHistorySnapshot) { s.Shards[0].Targets[2].Locations = s.Shards[0].Targets[0].Locations },
		"parser doubled a position": func(s *shardHistorySnapshot) {
			l := s.Shards[0].Targets[0].Locations
			s.Shards[0].Targets[0].Locations = append(l, l...)
		},
		"no shard at all": func(s *shardHistorySnapshot) { s.Shards = nil },
		"raw replaced after the digest": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString(append(slices.Clone(raw), ' '))
		},
	} {
		s := build()
		edit(&s)
		if err := checkShardHistory(s, route, targets, nil); err == nil {
			t.Error("shard-history receipt accepted:", name)
		}
	}

	// A degraded PG: acting index 2 is empty. Its absent entry is accepted
	// in place, and only there, and the receipt claims no full acting set.
	degraded := route
	degraded.Up, degraded.Acting = []int32{1, 3, crushItemNone, 0}, []int32{1, 3, crushItemNone, 0}
	lost := func() shardHistorySnapshot {
		s := build()
		s.Before.Up, s.Before.Acting = slices.Clone(degraded.Up), slices.Clone(degraded.Acting)
		s.After.Up, s.After.Acting = slices.Clone(degraded.Up), slices.Clone(degraded.Acting)
		s.Acting, s.AllActingShards, s.AbsentShards = slices.Clone(degraded.Acting), false, []int{2}
		s.Shards[2] = shardHistoryShard{Index: 2, OSD: crushItemNone, SPG: "4.2s2", Absent: true, Complete: true, LimitBytes: 64 << 10}
		return s
	}
	if err := checkShardHistory(lost(), degraded, targets, nil); err != nil {
		t.Fatal("degraded receipt refused:", err)
	}
	for name, edit := range map[string]func(*shardHistorySnapshot){
		"claims every acting shard":      func(s *shardHistorySnapshot) { s.AllActingShards = true },
		"no absent shard listed":         func(s *shardHistorySnapshot) { s.AbsentShards = nil },
		"another absent shard listed":    func(s *shardHistorySnapshot) { s.AbsentShards = []int{1} },
		"the empty position not absent":  func(s *shardHistorySnapshot) { s.Shards[2].Absent = false },
		"the empty position incomplete":  func(s *shardHistorySnapshot) { s.Shards[2].Complete = false },
		"the empty position was read":    func(s *shardHistorySnapshot) { s.Shards[2].Raw = s.Shards[1].Raw },
		"the empty position has a store": func(s *shardHistorySnapshot) { s.Shards[2].Whoami = "2" },
		"the empty position has targets": func(s *shardHistorySnapshot) { s.Shards[2].Targets = s.Shards[1].Targets },
		"the empty position elsewhere":   func(s *shardHistorySnapshot) { s.Shards[2].SPG = "4.2s1" },
		"a present shard absent": func(s *shardHistorySnapshot) {
			s.Shards[1].Absent = true
		},
	} {
		s := lost()
		edit(&s)
		if err := checkShardHistory(s, degraded, targets, nil); err == nil {
			t.Error("degraded shard-history receipt accepted:", name)
		}
	}
	if err := checkShardHistory(lost(), route, targets, nil); err == nil {
		t.Error("a degraded receipt accepted for the full placement")
	}

	// The stopped lost osd.2 read at the empty position: checked like a
	// present shard, attributed to osd.2, and only when it was asked for.
	read := func() shardHistorySnapshot {
		s := lost()
		full := build()
		s.Shards[2] = full.Shards[2]
		s.Shards[2].Absent, s.Shards[2].Lost = true, true
		two := int32(2)
		s.LostOSD = &two
		return s
	}
	if err := checkShardHistoryLost(read(), degraded, targets, nil, 2); err != nil {
		t.Fatal("the lost OSD's read refused:", err)
	}
	if err := checkShardHistoryLost(lost(), degraded, targets, nil, 2); err == nil {
		t.Error("a capture without the lost OSD's read accepted when it was asked for")
	}
	if err := checkShardHistory(read(), degraded, targets, nil); err == nil {
		t.Error("a lost OSD's read accepted when none was asked for")
	}
	for name, edit := range map[string]func(*shardHistorySnapshot){
		"another lost OSD":       func(s *shardHistorySnapshot) { three := int32(3); s.LostOSD = &three },
		"no lost OSD":            func(s *shardHistorySnapshot) { s.LostOSD = nil },
		"not recorded lost":      func(s *shardHistorySnapshot) { s.Shards[2].Lost = false },
		"not recorded absent":    func(s *shardHistorySnapshot) { s.Shards[2].Absent = false },
		"another store":          func(s *shardHistorySnapshot) { s.Shards[2].Whoami = "3" },
		"attributed to the slot": func(s *shardHistorySnapshot) { s.Shards[2].OSD = crushItemNone },
		"incomplete":             func(s *shardHistorySnapshot) { s.Shards[2].Complete = false },
		"behind its head":        func(s *shardHistorySnapshot) { s.Shards[2].LastComplete = "28'2" },
		"identity miscounted":    func(s *shardHistorySnapshot) { s.Shards[2].Targets[0].Locations = nil },
		"a present shard lost":   func(s *shardHistorySnapshot) { s.Shards[1].Lost = true },
	} {
		s := read()
		edit(&s)
		if err := checkShardHistoryLost(s, degraded, targets, nil, 2); err == nil {
			t.Error("lost-store receipt accepted:", name)
		}
	}
}

func TestShardHistoryAttributed(t *testing.T) {
	route := osdFixtureOracle{Up: []int32{1, 3, 2, 0}, Acting: []int32{1, 3, 2, 0}, Replicas: 4, Pool: 4, Name: "dst", PoolType: 3, ID: 1, PrimaryID: 1, Shard: 0, Epoch: 28, PGID: "4.2", Address: "v2:192.0.2.11:6800/1"}
	targets := []pgHistoryTarget{{Type: "client", Num: 4722, Inc: 9, TID: 2}}
	raw := []byte(`{"pg_log_t":{"log":[{"reqid":"client.4722.9:2"}],"dups":[]}}`)
	digest := sha256.Sum256(raw)
	zero := 0
	// Identical capture brackets at epoch 30 for requests judged at 28.
	at := func(epoch uint32) osdFixtureOracle {
		r := route
		r.Up, r.Acting, r.Epoch = slices.Clone(route.Up), slices.Clone(route.Acting), epoch
		return r
	}
	s := shardHistorySnapshot{Complete: true, Before: at(30), After: at(30), PGID: route.PGID, Acting: slices.Clone(route.Acting), AllActingShards: true}
	for i, osdID := range route.Acting {
		s.Shards = append(s.Shards, shardHistoryShard{Index: i, OSD: osdID, SPG: "4.2s" + strconv.Itoa(i), Whoami: strconv.Itoa(int(osdID)), Complete: true,
			Bytes: len(raw), LimitBytes: 64 << 10, SHA256: hex.EncodeToString(digest[:]), Raw: base64.StdEncoding.EncodeToString(raw),
			Head: "28'3", Tail: "0'0", LastUpdate: "28'3", LastComplete: "28'3", LastEntry: "28'3", LogEntries: 1,
			Targets: []struct {
				Reqid     string              `json:"reqid"`
				Locations []pgHistoryLocation `json:"locations"`
			}{{Reqid: targets[0].String(), Locations: []pgHistoryLocation{{Tier: "log", Version: "28'3", Op: "modify", ReturnCode: &zero}}}}})
	}
	// The receipt alone accepts the newer brackets: the gap the witness
	// closes.
	if err := checkShardHistory(s, route, targets, nil); err != nil {
		t.Fatal("receipt with identical brackets at a newer epoch refused:", err)
	}
	observe := func(epoch, since uint32) copyIntervalObservation {
		before, after, code := at(epoch), at(epoch), 0
		return copyIntervalObservation{Before: &before, After: &after, Code: &code,
			Query: &copyIntervalQuery{State: "active+clean", Epoch: epoch, Up: route.Up, Acting: route.Acting, PGID: "4.2s0", SameIntervalSince: since}}
	}
	if err := shardHistoryAttributed(s, observe(30, 29), route); !errors.Is(err, errCopyIntervalChanged) {
		t.Error("a capture in an interval that started after the requests' epoch was attributed:", err)
	}
	if err := shardHistoryAttributed(s, observe(30, 28), route); err != nil {
		t.Error("a capture in the requests' interval refused:", err)
	}
	if err := shardHistoryAttributed(s, observe(31, 25), route); err != nil {
		t.Error("an observation at a later map in the requests' interval refused:", err)
	}
	// An observation that predates the second bracket says nothing.
	if err := shardHistoryAttributed(s, observe(29, 28), route); err == nil || errors.Is(err, errCopyIntervalChanged) {
		t.Error("an observation before the capture's second bracket judged:", err)
	}
	// The same PG and interval observed through another of its objects is
	// no observation of the route, and says nothing about the interval.
	other := observe(30, 28)
	b := *other.Before
	b.Name, b.Hash, b.RawPGID = "another-object", 0x30af615c, "4.30af615c"
	other.Before, other.After = &b, &b
	if err := shardHistoryAttributed(s, other, route); err == nil || errors.Is(err, errCopyIntervalChanged) {
		t.Error("an observation of another object of the PG judged:", err)
	}
	for name, edit := range map[string]func(*copyIntervalObservation){
		"another primary": func(o *copyIntervalObservation) {
			b := *o.Before
			b.ID, b.PrimaryID, b.Shard = 3, 3, 1
			o.Before, o.After = &b, &b
		},
		"another acting set": func(o *copyIntervalObservation) { o.Query.Acting = []int32{1, 2, 3, 0} },
		"another spg":        func(o *copyIntervalObservation) { o.Query.PGID = "4.2s1" },
	} {
		o := observe(30, 28)
		edit(&o)
		if err := shardHistoryAttributed(s, o, route); !errors.Is(err, errCopyIntervalChanged) {
			t.Errorf("%s attributed to the requests' interval: %v", name, err)
		}
	}

	// Re-observation: an incomplete observation is taken again, a changed
	// interval ends the observations, and none complete is no verdict.
	seq := func(o ...copyIntervalObservation) (func() copyIntervalObservation, *int) {
		n := 0
		return func() copyIntervalObservation { n++; return o[min(n, len(o))-1] }, &n
	}
	incomplete := observe(30, 28)
	incomplete.Query, incomplete.QueryFailure = nil, "pg query returned -11"
	pause := func() {}
	next, n := seq(incomplete, observe(30, 28))
	if o, k, err := shardHistoryAwaitAttributed(next, s, route, 5, pause); err != nil || k != 2 || *n != 2 || o.Query.SameIntervalSince != 28 {
		t.Error("held interval after one incomplete observation:", k, err)
	}
	next, n = seq(observe(30, 29), observe(30, 28))
	if _, k, err := shardHistoryAwaitAttributed(next, s, route, 5, pause); !errors.Is(err, errCopyIntervalChanged) || k != 1 || *n != 1 {
		t.Error("a changed interval was observed again:", k, err)
	}
	next, n = seq(incomplete)
	if _, k, err := shardHistoryAwaitAttributed(next, s, route, 3, pause); err == nil || errors.Is(err, errCopyIntervalChanged) || k != 3 || *n != 3 {
		t.Error("no complete observation judged:", k, err)
	}

	// Precedence: every kind of observation, alone and combined with a
	// fault that a later check would read as an interval change, has one
	// class. An observation that cannot carry a verdict must not end the
	// observations, so each incomplete kind followed by a current held
	// observation is attributed at the second, and each changed kind ends
	// them at the first.
	type class int
	const (
		held class = iota
		incompleteClass
		changed
	)
	shard := func(o *copyIntervalObservation) {
		b := *o.Before
		b.ID, b.PrimaryID, b.Shard = 3, 3, 1
		o.Before, o.After = &b, &b
		o.Query.PGID = "4.2s1"
	}
	later := func(o *copyIntervalObservation) { o.Query.SameIntervalSince = 29 }
	object := func(o *copyIntervalObservation) {
		b := *o.Before
		b.Name, b.Hash = "dup-history-filler", 0x30af615c
		o.Before, o.After = &b, &b
	}
	kinds := map[string]struct {
		epoch, since uint32
		edits        []func(*copyIntervalObservation)
		want         class
	}{
		"current, held":                         {epoch: 30, since: 28, edits: nil, want: held},
		"current, later map":                    {epoch: 31, since: 28, edits: nil, want: held},
		"current, later interval":               {epoch: 30, since: 29, edits: []func(*copyIntervalObservation){later}, want: changed},
		"current, another primary shard":        {epoch: 30, since: 28, edits: []func(*copyIntervalObservation){shard}, want: changed},
		"current, another spg":                  {epoch: 30, since: 28, edits: []func(*copyIntervalObservation){func(o *copyIntervalObservation) { o.Query.PGID = "4.2s1" }}, want: changed},
		"current, another acting set":           {epoch: 30, since: 28, edits: []func(*copyIntervalObservation){func(o *copyIntervalObservation) { o.Query.Acting = []int32{1, 2, 3, 0} }}, want: changed},
		"stale before the bracket":              {epoch: 29, since: 28, edits: nil, want: incompleteClass},
		"stale, another primary shard":          {epoch: 29, since: 28, edits: []func(*copyIntervalObservation){shard}, want: incompleteClass},
		"stale, later interval":                 {epoch: 29, since: 29, edits: []func(*copyIntervalObservation){later}, want: incompleteClass},
		"older than the route, another shard":   {epoch: 27, since: 26, edits: []func(*copyIntervalObservation){shard}, want: incompleteClass},
		"another object":                        {epoch: 30, since: 28, edits: []func(*copyIntervalObservation){object}, want: incompleteClass},
		"another object, later interval":        {epoch: 30, since: 29, edits: []func(*copyIntervalObservation){object, later}, want: incompleteClass},
		"another object, another primary shard": {epoch: 30, since: 28, edits: []func(*copyIntervalObservation){object, shard}, want: incompleteClass},
		"stale, another object":                 {epoch: 29, since: 28, edits: []func(*copyIntervalObservation){object}, want: incompleteClass},
		"no query, another primary shard":       {epoch: 30, since: 28, edits: []func(*copyIntervalObservation){shard, func(o *copyIntervalObservation) { o.Query, o.QueryFailure = nil, "pg query returned -11" }}, want: incompleteClass},
		"refused query, later interval":         {epoch: 30, since: 29, edits: []func(*copyIntervalObservation){later, func(o *copyIntervalObservation) { c := -2; o.Code = &c }}, want: incompleteClass},
		"primary behind, later interval":        {epoch: 30, since: 29, edits: []func(*copyIntervalObservation){later, func(o *copyIntervalObservation) { o.Query.Epoch = 29 }}, want: incompleteClass},
		"records differ, another primary shard": {epoch: 30, since: 28, edits: []func(*copyIntervalObservation){shard, func(o *copyIntervalObservation) { a := *o.After; a.Epoch++; o.After = &a }}, want: incompleteClass},
		"record missing, later interval":        {epoch: 30, since: 29, edits: []func(*copyIntervalObservation){later, func(o *copyIntervalObservation) { o.After = nil }}, want: incompleteClass},
		"no record at all":                      {epoch: 30, since: 28, edits: []func(*copyIntervalObservation){func(o *copyIntervalObservation) { o.Before, o.After, o.PlacementFailure = nil, nil, "no map" }}, want: incompleteClass},
	}
	build := func(epoch, since uint32, edits []func(*copyIntervalObservation)) copyIntervalObservation {
		o := observe(epoch, since)
		for _, edit := range edits {
			edit(&o)
		}
		return o
	}
	for name, c := range kinds {
		err := shardHistoryAttributed(s, build(c.epoch, c.since, c.edits), route)
		got := held
		switch {
		case errors.Is(err, errCopyIntervalChanged):
			got = changed
		case err != nil:
			got = incompleteClass
		}
		if got != c.want {
			t.Errorf("%s judged as class %d, want %d: %v", name, got, c.want, err)
		}
		next, n := seq(build(c.epoch, c.since, c.edits), observe(30, 28))
		_, k, err := shardHistoryAwaitAttributed(next, s, route, 5, pause)
		switch c.want {
		case held:
			if err != nil || k != 1 || *n != 1 {
				t.Errorf("%s, then current: attributed at observation %d of %d: %v", name, k, *n, err)
			}
		case incompleteClass:
			if err != nil || k != 2 || *n != 2 {
				t.Errorf("%s, then current: %v at observation %d of %d; want attributed at the second", name, err, k, *n)
			}
		case changed:
			if !errors.Is(err, errCopyIntervalChanged) || k != 1 || *n != 1 {
				t.Errorf("%s, then current: %v at observation %d of %d; want a change at the first", name, err, k, *n)
			}
		}
	}
}
