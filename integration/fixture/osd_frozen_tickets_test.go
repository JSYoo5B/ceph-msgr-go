package main

import (
	"strings"
	"testing"
	"time"
)

// The rows that declare osd-frozen-tickets load on their erasure-capacity
// topology with a 120 s AUTH ticket and the ordinary 12 s service ticket;
// the same profile without the declaration keeps 12 s for both, and the
// capability is refused on another topology or with short tickets.
func TestOSDFrozenTicketsGiveTheDeclaringRowsLongAuthTickets(t *testing.T) {
	declared := 0
	for _, row := range ciRepositoryCatalog(t) {
		if !strings.Contains(","+row.Params["capabilities"]+",", ",osd-frozen-tickets,") {
			continue
		}
		declared++
		env := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": row.Params["osd_store"], "CEPH_MSGR_TEST_OSD_REPLICAS": row.Params["osd_replicas"],
			"CEPH_MSGR_TEST_OSD_PROFILE": row.Params["osd_profile"], "CEPH_MSGR_TEST_RUN": row.Params["test_run"], "CEPH_MSGR_TEST_CAPABILITIES": row.Params["capabilities"]}
		load := func(change map[string]string) (profile, error) {
			changed := copyProfileEnv(env)
			for key, value := range change {
				changed[key] = value
			}
			return loadProfile(func(name string) string { return changed[name] })
		}
		p, err := load(nil)
		if err != nil || !p.admits(capOSDFrozenTickets) {
			t.Fatalf("%s: the declared capability is not admitted: %v", row.ID, err)
		}
		if auth, service := fixtureTicketTTLs(p); auth != 120*time.Second || service != 12*time.Second {
			t.Fatalf("%s: ticket lifetimes %v and %v", row.ID, auth, service)
		}
		without := strings.ReplaceAll(","+row.Params["capabilities"]+",", ",osd-frozen-tickets,", ",")
		p, err = load(map[string]string{"CEPH_MSGR_TEST_CAPABILITIES": strings.Trim(without, ",")})
		if err != nil || p.admits(capOSDFrozenTickets) {
			t.Fatalf("%s: undeclared capability admitted: %v", row.ID, err)
		}
		if auth, service := fixtureTicketTTLs(p); auth != 12*time.Second || service != 12*time.Second {
			t.Fatalf("%s: the undeclared profile changed its ticket lifetimes: %v and %v", row.ID, auth, service)
		}
		for name, change := range map[string]map[string]string{
			"three OSDs":    {"CEPH_MSGR_TEST_OSD_REPLICAS": "3"},
			"MemStore":      {"CEPH_MSGR_TEST_OSD_STORE": "memstore"},
			"short tickets": {"CEPH_MSGR_TEST_SHORT_TICKETS": "1"},
		} {
			if p, err := load(change); err == nil && p.admits(capOSDFrozenTickets) {
				t.Errorf("%s with %s: the capability was admitted", row.ID, name)
			}
		}
	}
	if declared == 0 {
		t.Fatal("no row declares osd-frozen-tickets")
	}
}
