package main

import "testing"

func TestClassifyManagerPauseAttributesTheBeaconClient(t *testing.T) {
	const paused = 14132
	const line = "monclient(hunting): handle_auth_bad_method failed to auth with my available methods: (13) Permission denied"
	for _, tc := range []struct {
		name    string
		gid     uint64
		refusal managerRefusal
		want    string
	}{
		{"paused and registered", paused, managerRefusal{}, managerPauseUnrefused},
		{"dropped while paused", 0, managerRefusal{}, managerPauseUnrefused},
		{"refusal before MON attribution", paused, managerRefusal{Line: line}, managerPauseUnattributed},
		{"missing before MON attribution", 0, managerRefusal{Line: line}, managerPauseUnattributed},
		{"overdue beacon re-registered the refused GID", paused, managerRefusal{Line: line, Refused: []uint64{paused}}, managerPauseRegisteredStale},
		{"refused GID among others still registered", paused, managerRefusal{Line: line, Refused: []uint64{paused - 1, paused}}, managerPauseRegisteredStale},
		{"refused GID dropped", 0, managerRefusal{Line: line, Refused: []uint64{paused}}, managerPauseMissingRefused},
		{"only a module client refused", paused, managerRefusal{Line: line, Refused: []uint64{paused + 7}}, managerPauseOtherClient},
		{"missing with only another client refused", 0, managerRefusal{Line: line, Refused: []uint64{paused + 7}}, managerPauseOtherClient},
		{"new GID registered", paused + 9, managerRefusal{Line: line, Refused: []uint64{paused}}, managerPauseRespawned},
		{"new GID without refusal", paused + 9, managerRefusal{}, managerPauseRespawned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifyManagerPause(paused, tc.gid, tc.refusal); got != tc.want {
				t.Fatalf("state=%s want %s", got, tc.want)
			}
		})
	}
}

func TestParseConfigGetSecondsReadsNativeReplies(t *testing.T) {
	for _, tc := range []struct {
		data, option string
		want         float64
		ok           bool
	}{
		{`{"mon_mgr_beacon_grace":"30"}`, "mon_mgr_beacon_grace", 30, true},
		{`{"paxos_propose_interval":"1.000000"}`, "paxos_propose_interval", 1, true},
		{`{"mon_tick_interval":"5"}`, "mon_tick_interval", 5, true},
		{`{"mon_tick_interval":"5"}`, "mon_mgr_beacon_grace", 0, false},
		{`{"mon_tick_interval":"0"}`, "mon_tick_interval", 0, false},
		{`{"mon_tick_interval":"-5"}`, "mon_tick_interval", 0, false},
		{`{"mon_tick_interval":"5s"}`, "mon_tick_interval", 0, false},
		{`{"mon_tick_interval":"5","other":"1"}`, "mon_tick_interval", 0, false},
		{`not json`, "mon_tick_interval", 0, false},
	} {
		got, err := parseConfigGetSeconds([]byte(tc.data), tc.option)
		if (err == nil) != tc.ok || got != tc.want {
			t.Fatalf("%s %s: got %v, %v", tc.data, tc.option, got, err)
		}
	}
}

func TestManagerBeaconExpiryUsesLargestOwnedMonValues(t *testing.T) {
	e, err := newManagerBeaconExpiry([]map[string]float64{
		{"mon_mgr_beacon_grace": 30, "mon_tick_interval": 5, "paxos_propose_interval": 1},
		{"mon_mgr_beacon_grace": 40, "mon_tick_interval": 5, "paxos_propose_interval": 1},
		{"mon_mgr_beacon_grace": 30, "mon_tick_interval": 7, "paxos_propose_interval": 0.5},
	})
	if err != nil || e.Grace != 40 || e.Tick != 7 || e.Propose != 1 || e.Bound != 48 {
		t.Fatal("beacon expiry bound is not the largest owned MON values", e, err)
	}
	if _, err := newManagerBeaconExpiry(nil); err == nil {
		t.Fatal("bound accepted without any MON")
	}
	if _, err := newManagerBeaconExpiry([]map[string]float64{{"mon_mgr_beacon_grace": 30, "mon_tick_interval": 5}}); err == nil {
		t.Fatal("bound accepted without paxos_propose_interval")
	}
}
