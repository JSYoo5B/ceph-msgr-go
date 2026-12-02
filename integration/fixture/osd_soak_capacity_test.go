package main

import "testing"

func TestOSDSoakCapacityOverrideIsClosedAndFinite(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  map[string]string
		want int64
	}{
		{"soak", map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "3", "CEPH_MSGR_TEST_OSD_SOAK": "4m"}, soakOSDBlockSize},
		{"hour steady", map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "3", "CEPH_MSGR_TEST_OSD_SOAK": "60m", "CEPH_MSGR_TEST_RUN": "^TestCephOSDSoakIntegration$"}, soakLongOSDBlockSize},
		{"hour failover", map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "3", "CEPH_MSGR_TEST_OSD_SOAK": "60m", "CEPH_MSGR_TEST_RUN": "^TestCephOSDSoakFailoverIntegration$"}, soakLongOSDBlockSize},
		{"ordinary replicated", map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "3"}, 0},
		{"single BlueStore", map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_SOAK": "4m"}, 0},
		{"MemStore", map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_SOAK": "4m"}, 0},
		{"other selector", map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "3", "CEPH_MSGR_TEST_OSD_SOAK": "4m", "CEPH_MSGR_TEST_RUN": "^TestCephOSDStatIntegration$"}, 0},
		{"no OSD", map[string]string{}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := loadProfile(func(key string) string { return tc.env[key] })
			if tc.name == "other selector" {
				// No admitted soak parent must be refused before allocating
				// any devices, rather than fail the receipt gate after a run.
				if err == nil {
					t.Fatal("non-soak selection reached fixture startup")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := fixtureOSDBlockSize(p); got != tc.want {
				t.Fatalf("block-size override = %d, want %d", got, tc.want)
			}
		})
	}
}

// A workload's static timeout holds its configured interval and the test's
// own setup, recovery and cleanup; the 30-minute OSD bound would stop a
// 60-minute workload halfway.
func TestOSDSoakTimeoutHoldsTheConfiguredInterval(t *testing.T) {
	base := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "3"}
	for _, tc := range []struct {
		soak, run, want string
	}{
		{"4m", "", "30m"},
		{"60m", "^TestCephOSDSoakIntegration$", "1h10m0s"},
		{"60m", "^TestCephOSDSoakFailoverIntegration$", "1h10m0s"},
		{"60m", "", "2h20m0s"},
	} {
		env := map[string]string{"CEPH_MSGR_TEST_OSD_SOAK": tc.soak, "CEPH_MSGR_TEST_RUN": tc.run}
		for key, value := range base {
			env[key] = value
		}
		p, err := loadProfile(func(key string) string { return env[key] })
		if err != nil {
			t.Fatal(tc, err)
		}
		if p.testTimeout != tc.want {
			t.Fatalf("%s %s: test timeout %s, want %s", tc.soak, tc.run, p.testTimeout, tc.want)
		}
		env["CEPH_MSGR_TEST_TIMEOUT"] = "5m"
		if p, err = loadProfile(func(key string) string { return env[key] }); err != nil || p.testTimeout != "5m" {
			t.Fatal("an explicit timeout no longer wins", p.testTimeout, err)
		}
	}
}
