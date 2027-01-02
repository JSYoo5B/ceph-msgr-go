package integration_test

import (
	"fmt"
	"testing"
)

func TestMatchDupHistory(t *testing.T) {
	want := []dupHistoryRequest{
		{Label: "seed", Reqid: "client.4700.6:1", Version: "30'1", UserVersion: 1},
		{Label: "K", Reqid: "client.4700.7:2", Version: "30'2", UserVersion: 2},
		{Label: "P", Reqid: "client.4700.9:3", Version: "30'3", UserVersion: 3},
		{Label: "S", Reqid: "client.4700.5:1", Version: "30'3", UserVersion: 1, Extra: true},
		{Label: "F1", Reqid: "client.4700.11:4", Version: "30'4", UserVersion: 4},
		{Label: "F2", Reqid: "client.4700.11:5", Version: "30'5", UserVersion: 5},
	}
	// Synthetic dump text; no daemon produced it.
	entry := func(r dupHistoryRequest, extras ...dupHistoryRequest) string {
		text := `{"op":"modify","object":"x","version":"` + r.Version + `","prior_version":"0'0","reqid":"` + r.Reqid + `","extra_reqids":[`
		for i, e := range extras {
			if i > 0 {
				text += ","
			}
			text += fmt.Sprintf(`{"reqid":"%s","user_version":"%d"}`, e.Reqid, e.UserVersion)
		}
		return text + `],"mtime":"0.0","return_code":0}`
	}
	dup := func(r dupHistoryRequest) string {
		return fmt.Sprintf(`{"reqid":"%s","version":"%s","user_version":"%d","return_code":"0"}`, r.Reqid, r.Version, r.UserVersion)
	}
	dump := func(head, tail string, dups []string, log []string) []byte {
		join := func(items []string) string {
			text := ""
			for i, item := range items {
				if i > 0 {
					text += ","
				}
				text += item
			}
			return text
		}
		return []byte(`{"pg_log_t":{"head":"` + head + `","tail":"` + tail + `","log":[` + join(log) + `],"dups":[` + join(dups) + `]}}`)
	}
	seed, k, p, s, f1, f2 := want[0], want[1], want[2], want[3], want[4], want[5]
	for name, c := range map[string]struct {
		raw      []byte
		collapse bool
		want     dupHistoryPosition
	}{
		"nothing trimmed":        {raw: dump("30'5", "0'0", nil, []string{entry(seed), entry(k), entry(p, s), entry(f1), entry(f2)}), collapse: false, want: dupHistoryPosition{First: 0, Log: 0}},
		"K is a duplicate":       {raw: dump("30'5", "30'2", []string{dup(seed), dup(k)}, []string{entry(p, s), entry(f1), entry(f2)}), collapse: false, want: dupHistoryPosition{First: 0, Log: 2}},
		"P and S are duplicates": {raw: dump("30'5", "30'3", []string{dup(seed), dup(k), dup(p), dup(s)}, []string{entry(f1), entry(f2)}), collapse: false, want: dupHistoryPosition{First: 0, Log: 4}},
		"K evicted":              {raw: dump("30'5", "30'4", []string{dup(p), dup(s), dup(f1)}, []string{entry(f2)}), collapse: false, want: dupHistoryPosition{First: 2, Log: 5}},
		"S outlives P":           {raw: dump("30'5", "30'4", []string{dup(s), dup(f1)}, []string{entry(f2)}), collapse: false, want: dupHistoryPosition{First: 3, Log: 5}},
		"persisted, one key":     {raw: dump("30'5", "30'3", []string{dup(seed), dup(k), dup(p)}, []string{entry(f1), entry(f2)}), collapse: true, want: dupHistoryPosition{First: 0, Log: 4}},
		"persisted, then more":   {raw: dump("30'5", "30'4", []string{dup(k), dup(p), dup(f1)}, []string{entry(f2)}), collapse: true, want: dupHistoryPosition{First: 1, Log: 5}},
		"persisted, untrimmed P": {raw: dump("30'5", "30'2", []string{dup(k)}, []string{entry(p, s), entry(f1), entry(f2)}), collapse: true, want: dupHistoryPosition{First: 1, Log: 2}},
	} {
		head, tail, records, err := parsePGLogRecords(c.raw)
		if err != nil {
			t.Fatal(name, err)
		}
		got, err := matchDupHistory(head, tail, records, want, c.collapse)
		if err != nil || got != c.want {
			t.Errorf("%s: %+v %v; want %+v", name, got, err, c.want)
		}
	}
	other := dupHistoryRequest{Reqid: "client.4800.11:4", Version: "30'4", UserVersion: 4}
	stale := k
	stale.UserVersion = 9
	moved := f1
	moved.Version = "30'6"
	for name, c := range map[string]struct {
		raw      []byte
		collapse bool
	}{
		"live log without S":           {raw: dump("30'5", "30'3", []string{dup(k), dup(p)}, []string{entry(f1), entry(f2)}), collapse: false},
		"persisted S beside P":         {raw: dump("30'5", "30'3", []string{dup(k), dup(p), dup(s)}, []string{entry(f1), entry(f2)}), collapse: true},
		"a request is missing":         {raw: dump("30'5", "30'2", []string{dup(seed), dup(k)}, []string{entry(p, s), entry(f2)}), collapse: false},
		"a duplicate is missing":       {raw: dump("30'5", "30'3", []string{dup(seed), dup(p), dup(s)}, []string{entry(f1), entry(f2)}), collapse: false},
		"a foreign writer":             {raw: dump("30'5", "30'3", []string{dup(k), dup(p), dup(s)}, []string{entry(other), entry(f2)}), collapse: false},
		"a foreign oldest record":      {raw: dump("30'5", "30'4", []string{dup(other)}, []string{entry(f2)}), collapse: false},
		"out of order":                 {raw: dump("30'5", "30'2", []string{dup(k), dup(seed)}, []string{entry(p, s), entry(f1), entry(f2)}), collapse: false},
		"another user version":         {raw: dump("30'5", "30'2", []string{dup(seed), dup(stale)}, []string{entry(p, s), entry(f1), entry(f2)}), collapse: false},
		"S as its own entry":           {raw: dump("30'5", "0'0", nil, []string{entry(seed), entry(k), entry(p), entry(s), entry(f1), entry(f2)}), collapse: false},
		"S on another entry":           {raw: dump("30'5", "0'0", nil, []string{entry(seed), entry(k), entry(p), entry(f1, s), entry(f2)}), collapse: false},
		"the last request is missing":  {raw: dump("30'4", "0'0", nil, []string{entry(seed), entry(k), entry(p, s), entry(f1)}), collapse: false},
		"head past the last request":   {raw: dump("30'6", "0'0", nil, []string{entry(seed), entry(k), entry(p, s), entry(f1), entry(f2)}), collapse: false},
		"a record newer than all":      {raw: dump("30'6", "0'0", nil, []string{entry(seed), entry(k), entry(p, s), entry(f1), entry(f2), entry(moved)}), collapse: false},
		"a duplicate after an entry":   {raw: dump("30'5", "30'2", []string{dup(seed)}, []string{entry(k), entry(p, s), entry(f1), entry(f2), dup(f2)}), collapse: false},
		"a duplicate newer than tail":  {raw: dump("30'5", "30'1", []string{dup(seed), dup(k)}, []string{entry(p, s), entry(f1), entry(f2)}), collapse: false},
		"an entry not after the tail":  {raw: dump("30'5", "30'3", []string{dup(seed), dup(k)}, []string{entry(p, s), entry(f1), entry(f2)}), collapse: false},
		"an empty dump":                {raw: dump("30'5", "30'5", nil, nil), collapse: false},
		"an unparsable tail":           {raw: dump("30'5", "30-2", []string{dup(seed), dup(k)}, []string{entry(p, s), entry(f1), entry(f2)}), collapse: false},
		"the newest request a version": {raw: dump("30'5", "0'0", nil, []string{entry(seed), entry(k), entry(p, s), entry(f1), entry(moved)}), collapse: false},
	} {
		head, tail, records, err := parsePGLogRecords(c.raw)
		if err != nil {
			t.Fatal(name, err)
		}
		if got, err := matchDupHistory(head, tail, records, want, c.collapse); err == nil {
			t.Errorf("%s: accepted as %+v", name, got)
		}
	}
	if _, _, _, err := parsePGLogRecords([]byte(`{"pg_log_t":{"head":"30'1","tail":"0'0","log":[],"dups":[{"reqid":"client.1.1:1","version":"0'1","user_version":"x"}]}}`)); err == nil {
		t.Error("an unparsable user version was read")
	}
	if _, _, _, err := parsePGLogRecords([]byte(`{"op_log":{}}`)); err == nil {
		t.Error("a dump without pg_log_t was read")
	}
	// The copy's extra request ID is the newest request: the head is its
	// entry's version.
	head, tail, records, err := parsePGLogRecords(dump("30'3", "0'0", nil, []string{entry(seed), entry(k), entry(p, s)}))
	if got, err2 := matchDupHistory(head, tail, records, want[:4], false); err != nil || err2 != nil || got != (dupHistoryPosition{First: 0, Log: 0}) {
		t.Error("a dump ending in an extra request ID refused", got, err, err2)
	}
	probe := `{"op":"%s","object":"4:50ecdf02:::ceph-msgr-owned-pool-probe:head","version":"%s","prior_version":"0'0","reqid":"%s","extra_reqids":[],"mtime":"0.0","return_code":0}`
	modify, remove := fmt.Sprintf(probe, "modify", "25'1", "client.14632.0:1"), fmt.Sprintf(probe, "delete", "25'2", "client.14632.0:2")
	_, _, records, _ = parsePGLogRecords(dump("30'5", "0'0", nil, []string{modify, remove, entry(seed)}))
	if got, err := createProbe(records, 4700); err != nil || len(got) != 2 || got[0].Reqid != "client.14632.0:1" || got[1].Version != "25'2" || !got[0].Probe {
		t.Error("the create probe was not read", got, err)
	}
	for name, raw := range map[string][]byte{
		"by this client":  []byte(fmt.Sprintf(`{"pg_log_t":{"head":"25'2","tail":"0'0","log":[%s,%s],"dups":[]}}`, fmt.Sprintf(probe, "modify", "25'1", "client.4700.0:1"), remove)),
		"removal missing": dump("30'5", "0'0", nil, []string{modify, entry(seed)}),
		"another object":  dump("30'5", "0'0", nil, []string{entry(seed), remove}),
		"order reversed":  dump("30'5", "0'0", nil, []string{remove, modify}),
		"one record only": dump("30'5", "0'0", nil, []string{modify}),
		"already trimmed": dump("30'5", "25'2", []string{dup(seed), dup(k)}, []string{entry(p, s)}),
	} {
		_, _, records, _ := parsePGLogRecords(raw)
		if got, err := createProbe(records, 4700); err == nil {
			t.Errorf("create probe %s accepted: %+v", name, got)
		}
	}
	p0 := dupHistoryPosition{First: 2, Log: 5}
	for i, tier := range []string{"evicted", "evicted", "dups", "dups", "dups", "log"} {
		if p0.tier(i) != tier {
			t.Errorf("request %d: %s, want %s", i, p0.tier(i), tier)
		}
	}
}

func TestDupHistoryBoundaries(t *testing.T) {
	// Requests: seed 0, K 1, P 2, S 3 (P's extra), F1 4, F2 5, F3 6.
	const ki, pi, si = 1, 2, 3
	for name, c := range map[string]struct {
		p  dupHistoryPosition
		ok bool
	}{
		"P oldest, S beside it":        {p: dupHistoryPosition{First: 2, Log: 5}, ok: true},
		"F1 oldest, K, P and S gone":   {p: dupHistoryPosition{First: 4, Log: 6}, ok: false},
		"S oldest, P gone with K":      {p: dupHistoryPosition{First: 3, Log: 6}, ok: false},
		"F2 oldest, no duplicate left": {p: dupHistoryPosition{First: 5, Log: 5}, ok: false},
		"K still a duplicate":          {p: dupHistoryPosition{First: 1, Log: 5}, ok: false},
		"P still an ordinary entry":    {p: dupHistoryPosition{First: 2, Log: 2}, ok: false},
	} {
		if err := evictionBoundary(c.p, ki, pi, si); (err == nil) != c.ok {
			t.Errorf("eviction boundary %s %+v: %v", name, c.p, err)
		}
	}
	if evictionBoundary(dupHistoryPosition{First: 3, Log: 5}, ki, 3, 4) == nil {
		t.Error("eviction boundary accepted a P that is not K's successor")
	}
	live := dupHistoryPosition{First: 0, Log: 6}
	for name, c := range map[string]struct {
		p  dupHistoryPosition
		ok bool
	}{
		"at the live position":           {p: live, ok: true},
		"P and S still ordinary entries": {p: dupHistoryPosition{First: 0, Log: 2}, ok: false},
		"K still an ordinary entry":      {p: dupHistoryPosition{First: 0, Log: 1}, ok: false},
		"trimmed less, K a duplicate":    {p: dupHistoryPosition{First: 0, Log: 5}, ok: false},
		"trimmed past the primary":       {p: dupHistoryPosition{First: 1, Log: 7}, ok: false},
		"K evicted on the shard":         {p: dupHistoryPosition{First: 2, Log: 6}, ok: false},
	} {
		if err := shardPersistedVerdict(c.p, live, ki, pi, si); (err == nil) != c.ok {
			t.Errorf("shard verdict %s %+v: %v", name, c.p, err)
		}
	}
	if shardPersistedVerdict(dupHistoryPosition{First: 0, Log: 2}, dupHistoryPosition{First: 0, Log: 2}, ki, pi, si) == nil {
		t.Error("shard verdict accepted P and S as ordinary entries at an equal live position")
	}
	// After the eviction the live log begins at P.
	gone := dupHistoryPosition{First: 2, Log: 5}
	for name, c := range map[string]struct {
		p  dupHistoryPosition
		ok bool
	}{
		"at the live position":           {p: gone, ok: true},
		"K still persisted":              {p: dupHistoryPosition{First: 1, Log: 5}, ok: false},
		"P gone from the store as well":  {p: dupHistoryPosition{First: 3, Log: 5}, ok: false},
		"trimmed less, F1 an entry":      {p: dupHistoryPosition{First: 2, Log: 4}, ok: false},
		"trimmed past the primary":       {p: dupHistoryPosition{First: 2, Log: 6}, ok: false},
		"the phase-1 position persisted": {p: dupHistoryPosition{First: 0, Log: 6}, ok: false},
	} {
		if err := shardEvictedVerdict(c.p, gone, ki, pi, si); (err == nil) != c.ok {
			t.Errorf("evicted shard verdict %s %+v: %v", name, c.p, err)
		}
	}
	for name, live := range map[string]dupHistoryPosition{
		"K still a live duplicate": {First: 1, Log: 5},
		"P evicted with K":         {First: 3, Log: 5},
	} {
		if shardEvictedVerdict(live, live, ki, pi, si) == nil {
			t.Errorf("evicted shard verdict accepted an equal live position where %s: %+v", name, live)
		}
	}
	// The F1-oldest suffix is a valid suffix to the matcher; only the
	// boundary check refuses it.
	want := []dupHistoryRequest{
		{Label: "seed", Reqid: "client.4700.6:1", Version: "30'1", UserVersion: 1},
		{Label: "K", Reqid: "client.4700.7:2", Version: "30'2", UserVersion: 2},
		{Label: "P", Reqid: "client.4700.9:3", Version: "30'3", UserVersion: 3},
		{Label: "S", Reqid: "client.4700.5:1", Version: "30'3", UserVersion: 1, Extra: true},
		{Label: "F1", Reqid: "client.4700.11:4", Version: "30'4", UserVersion: 4},
		{Label: "F2", Reqid: "client.4700.11:5", Version: "30'5", UserVersion: 5},
	}
	raw := []byte(`{"pg_log_t":{"head":"30'5","tail":"30'4","log":[{"op":"modify","object":"x","version":"30'5","prior_version":"30'4","reqid":"client.4700.11:5","extra_reqids":[],"mtime":"0.0","return_code":0}],` +
		`"dups":[{"reqid":"client.4700.11:4","version":"30'4","user_version":"4","return_code":"0"}]}}`)
	head, tail, records, err := parsePGLogRecords(raw)
	if err != nil {
		t.Fatal(err)
	}
	p, err := matchDupHistory(head, tail, records, want, false)
	if err != nil || p != (dupHistoryPosition{First: 4, Log: 5}) {
		t.Fatal("the F1-oldest suffix", p, err)
	}
	if evictionBoundary(p, ki, pi, si) == nil {
		t.Error("eviction boundary accepted the F1-oldest suffix")
	}
}
