package main

import "testing"

func TestClientCapCountersSelectOwnedRank(t *testing.T) {
	raw := []byte(`{"mds_client_metrics-fs":[
 {"labels":{"client":"client.9","rank":"1"},"counters":{"cap_hits":3}},
 {"labels":{"client":"client.8","rank":"0"},"counters":{"cap_hits":4}},
 {"labels":{"client":"client.9","rank":"0"},"counters":{"cap_hits":7,"cap_miss":8,"other":2}}]}`)
	counters, err := clientCapCounters(raw, "fs", 9)
	if err != nil || len(counters) != 2 || counters["cap_hits"] != 7 || counters["cap_miss"] != 8 {
		t.Fatal(counters, err)
	}
	if _, err := clientCapCounters(raw, "fs", 8); err == nil {
		t.Fatal("incomplete counters accepted")
	}
	if other, err := clientCapCounters(raw, "different", 9); err != nil || other != nil {
		t.Fatal(other, err)
	}
}
