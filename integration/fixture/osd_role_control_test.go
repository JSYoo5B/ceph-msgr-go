package main

import (
	"errors"
	"strings"
	"testing"
)

func TestScanOSDRoleMONLogCountsTheSubjectAndStockOSD(t *testing.T) {
	log := strings.Join([]string{
		"debug 2026-12-06T09:00:00.000+0000 7f 0 mon.a@0(leader).osd e17 got preprocess_boot message from entity with insufficient capsallow r",
		"debug 2026-12-06T09:00:01.000+0000 7f 0 mon.a@0(leader).osd e17 preprocess_boot on fsid 11111111-1111-1111-1111-111111111111 != 22222222-2222-2222-2222-222222222222",
		"debug 2026-12-06T09:00:02.000+0000 7f 0 mon.a@0(leader).osd e17 preprocess_boot on fsid 33333333-3333-3333-3333-333333333333 != 22222222-2222-2222-2222-222222222222",
		"debug 2026-12-06T09:00:02.500+0000 7f 0 log_channel(cluster) log [INF] : disallowing boot of OSD osd.1 v2:10.0.0.1:6800/1 because the osd lacks CEPH_FEATURE_SERVER_REEF",
		"debug 2026-12-06T09:00:02.500+0000 7f 0 log_channel(cluster) log [INF] : disallowing boot of OSD osd.1 v2:10.0.0.1:6800/1 because the osd lacks CEPH_FEATURE_SERVER_SQUID",
		"debug 2026-12-06T09:00:02.600+0000 7f 0 log_channel(cluster) log [INF] : disallowing boot of OSD osd.12 v2:10.0.0.1:6800/1 because the osd lacks CEPH_FEATURE_SERVER_REEF",
		"debug 2026-12-06T09:00:03.000+0000 7f 7 mon.a@0(leader).osd e17 preprocess_boot from osd.1 v2:10.0.0.1:6800/1 clashes with existing osd: different fsid (ours: a ; theirs: b)",
		"debug 2026-12-06T09:00:04.000+0000 7f 7 mon.a@0(leader).osd e17 preprocess_boot from osd.12 v2:10.0.0.1:6800/1 clashes with existing osd: different fsid (ours: a ; theirs: b)",
		"debug 2026-12-06T09:00:05.000+0000 7f 10 mon.a@0(leader).osd e17 preprocess_boot from osd.1 v2:10.0.0.1:6800/1",
		"debug 2026-12-06T09:00:06.000+0000 7f 0 log_channel(cluster) log [DBG] : osd.0 reported failed by osd.1",
		"debug 2026-12-06T09:00:06.100+0000 7f 0 log_channel(cluster) log [DBG] : osd.0 reported failed by osd.12",
		"debug 2026-12-06T09:00:07.000+0000 7f 0 log_channel(cluster) log [DBG] : osd.0 failure report canceled by osd.1",
		"debug 2026-12-06T09:00:08.000+0000 7f 0 log_channel(cluster) log [DBG] : osd.1 reported failed by osd.0",
		"debug 2026-12-06T09:00:09.000+0000 7f 0 log_channel(cluster) log [INF] : osd.1 failed (root=default) (1 reporters from different host after 21.0 >= grace 20.0)",
		"debug 2026-12-06T09:00:09.100+0000 7f 0 log_channel(cluster) log [INF] : osd.11 failed (root=default) (1 reporters from different host after 21.0 >= grace 20.0)",
		"debug 2026-12-06T09:00:10.000+0000 7f 0 log_channel(cluster) log [INF] : osd.1 marked itself dead as of e30",
	}, "\n")
	var counts osdRoleMONLogCounts
	err := scanOSDRoleMONLog(strings.NewReader(log), 1, 0, "11111111-1111-1111-1111-111111111111", 1<<20, &counts)
	want := osdRoleMONLogCounts{Caps: 1, FSID: 1, Reef: 1, Squid: 1, UUID: 1, Reported: 1, Canceled: 1, ReportedByPeer: 1, Failed: 1, MarkedDead: 1}
	if err != nil || counts != want {
		t.Fatalf("counts of osd.1 and osd.0: %+v %v", counts, err)
	}
	if err := scanOSDRoleMONLog(strings.NewReader(log), 1, 0, "x", 64, &counts); !errors.Is(err, errContainerLogExceedsBound) {
		t.Fatal("an oversized log was not refused", err)
	}
}

func TestScanOSDRoleOSDLogCountsWrongFSIDPingsOfTheSubject(t *testing.T) {
	log := strings.Join([]string{
		"debug 2026-12-06T09:00:00.000+0000 7f 20 osd.0 30 handle_osd_ping from osd.1 v2:10.0.0.1:6802/1 bad fsid 11111111-1111-1111-1111-111111111111 != 22222222-2222-2222-2222-222222222222",
		"debug 2026-12-06T09:00:01.000+0000 7f 20 osd.0 30 handle_osd_ping from osd.12 v2:10.0.0.1:6802/1 bad fsid 11111111-1111-1111-1111-111111111111 != 22222222-2222-2222-2222-222222222222",
		"debug 2026-12-06T09:00:02.000+0000 7f 20 osd.0 30 handle_osd_ping from osd.1 v2:10.0.0.1:6802/1 bad fsid 33333333-3333-3333-3333-333333333333 != 22222222-2222-2222-2222-222222222222",
		"debug 2026-12-06T09:00:03.000+0000 7f 20 osd.0 30 handle_osd_ping osd.1 ping",
	}, "\n")
	var counts osdRoleOSDLogCounts
	err := scanOSDRoleOSDLog(strings.NewReader(log), 1, "11111111-1111-1111-1111-111111111111", 1<<20, &counts)
	if err != nil || counts != (osdRoleOSDLogCounts{BadFSID: 1}) {
		t.Fatalf("wrong-FSID pings of osd.1: %+v %v", counts, err)
	}
	if err := scanOSDRoleOSDLog(strings.NewReader(log), 1, "x", 64, &counts); !errors.Is(err, errContainerLogExceedsBound) {
		t.Fatal("an oversized log was not refused", err)
	}
}
