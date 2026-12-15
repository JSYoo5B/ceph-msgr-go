package main

import (
	"testing"
	"time"
)

// pausedMonitorSelector is the exact selection of the native test that
// declares mon-pause (its //scenario:row declarations).
const pausedMonitorSelector = "^TestCephPausedMonitorIntegration$"

func monPauseProfile(overrides map[string]string) (profile, error) {
	values := map[string]string{"CEPH_MSGR_TEST_RUN": pausedMonitorSelector, "CEPH_MSGR_TEST_CAPABILITIES": "mon-pause"}
	for key, value := range overrides {
		values[key] = value
	}
	return loadProfile(func(key string) string { return values[key] })
}

// Only the paused-MON cell, selected alone with mon-pause on the three-MON/
// two-MGR fixture, gets 120 s AUTH tickets; service tickets and every other
// selection keep the ordinary 12 s, so the renewal cells of the broad rows
// still renew within their run.
func TestMonPauseTicketValidityFollowsSelection(t *testing.T) {
	for name, overrides := range map[string]map[string]string{
		"container secure": {"CEPH_MSGR_TEST_KEY_TYPE": "aes256k", "CEPH_MSGR_TEST_SERVICE_CIPHER": "aes256k", "CEPH_MSGR_TEST_IP_FAMILY": "6"},
		"host crc":         {"CEPH_MSGR_TEST_KEY_TYPE": "aes", "CEPH_MSGR_TEST_SERVICE_CIPHER": "aes", "CEPH_MSGR_TEST_RUNTIME": "host", "CEPH_MSGR_TEST_CONNECTION_MODE": "crc"},
	} {
		p, err := monPauseProfile(overrides)
		if err != nil {
			t.Fatal(name, err)
		}
		if !p.admits(capMONPause) {
			t.Fatal("paused-MON cell not admitted", name)
		}
		if auth, service := fixtureTicketTTLs(p); auth != 120*time.Second || service != 12*time.Second {
			t.Fatal("paused-MON cell ticket validity", name, auth, service)
		}
	}
	for name, overrides := range map[string]map[string]string{
		"broad":           {"CEPH_MSGR_TEST_RUN": "", "CEPH_MSGR_TEST_CAPABILITIES": ""},
		"undeclared cell": {"CEPH_MSGR_TEST_CAPABILITIES": ""},
		"pause cells":     {"CEPH_MSGR_TEST_RUN": "^TestCephPaused(Manager|Monitor)Integration$", "CEPH_MSGR_TEST_CAPABILITIES": ""},
	} {
		p, err := monPauseProfile(overrides)
		if err != nil {
			t.Fatal(name, err)
		}
		if p.admits(capMONPause) {
			t.Fatal("mon-pause admitted without its declaration", name)
		}
		if auth, service := fixtureTicketTTLs(p); auth != 12*time.Second || service != 12*time.Second {
			t.Fatal("unselected profile lost the ordinary ticket validity", name, auth, service)
		}
	}
	for name, overrides := range map[string]map[string]string{
		"wider":   {"CEPH_MSGR_TEST_RUN": "^TestCephPaused.*Integration$"},
		"one MGR": {"CEPH_MSGR_TEST_MGR_COUNT": "1"},
		"OSD":     {"CEPH_MSGR_TEST_OSD": "1"},
	} {
		if p, err := monPauseProfile(overrides); err == nil {
			t.Fatal("mon-pause accepted outside one exact test on the three-MON/two-MGR fixture", name, p.testRun)
		}
	}
}
