package integration_test

import (
	"testing"
)

func TestCopyUncommittedReceiverJudgement(t *testing.T) {
	route := osdFixtureOracle{Up: []int32{2, 0, 1}, Acting: []int32{2, 0, 1}, Replicas: 3, MinSize: 2, Pool: 4, Name: "destination", ID: 2, PrimaryID: 2, Shard: -1, Epoch: 23, PGID: "4.1", RawPGID: "4.abc"}
	sample := func() copyReplicaSnapshot {
		return copyReplicaSnapshot{opsInFlightSnapshot: opsInFlightSnapshot{Complete: true, Before: route, After: route, OSD: 1, PGID: route.PGID}, Repops: []copyReplicaTransaction{{Reqid: "client.47.33:2", PGID: "4.1", Epoch: 23, MinEpoch: 21, Object: hobjectHead(route), FlagPoint: "started", Version: "23'4", Events: []string{"initiated", "started"}}}}
	}
	if _, err := checkCopyReceiver(sample(), route, 1, "client.47.33:2"); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*copyReplicaSnapshot){
		"incomplete":                     func(s *copyReplicaSnapshot) { s.Complete = false },
		"failure":                        func(s *copyReplicaSnapshot) { s.Failures = []string{"native error"} },
		"absence claim":                  func(s *copyReplicaSnapshot) { s.AbsenceEstablished = true },
		"wrong receiver":                 func(s *copyReplicaSnapshot) { s.OSD = 0 },
		"moved epoch":                    func(s *copyReplicaSnapshot) { s.After.Epoch++ },
		"no receiver transaction":        func(s *copyReplicaSnapshot) { s.Repops = nil },
		"duplicate receiver transaction": func(s *copyReplicaSnapshot) { s.Repops = append(s.Repops, s.Repops[0]) },
		"wrong identity":                 func(s *copyReplicaSnapshot) { s.Repops[0].Reqid = "client.47.33:3" },
		"wrong PG":                       func(s *copyReplicaSnapshot) { s.Repops[0].PGID = "4.2" },
		"wrong epoch":                    func(s *copyReplicaSnapshot) { s.Repops[0].Epoch++ },
		"bad minimum epoch":              func(s *copyReplicaSnapshot) { s.Repops[0].MinEpoch = 24 },
		"wrong object":                   func(s *copyReplicaSnapshot) { s.Repops[0].Object = "other" },
		"wrong receiver point":           func(s *copyReplicaSnapshot) { s.Repops[0].FlagPoint = "commit sent" },
		"wrong snapshot PG":              func(s *copyReplicaSnapshot) { s.PGID = "4.2" },
		"no version":                     func(s *copyReplicaSnapshot) { s.Repops[0].Version = "" },
		"zero version":                   func(s *copyReplicaSnapshot) { s.Repops[0].Version = "0'0" },
		"not started":                    func(s *copyReplicaSnapshot) { s.Repops[0].Events = []string{"initiated"} },
		"committed":                      func(s *copyReplicaSnapshot) { s.Repops[0].Events = append(s.Repops[0].Events, "commit_sent") },
		"done":                           func(s *copyReplicaSnapshot) { s.Repops[0].Events = append(s.Repops[0].Events, "done") },
	} {
		t.Run(name, func(t *testing.T) {
			s := sample()
			edit(&s)
			if _, err := checkCopyReceiver(s, route, 1, "client.47.33:2"); err == nil {
				t.Fatal("invalid replica evidence accepted")
			}
		})
	}
}
