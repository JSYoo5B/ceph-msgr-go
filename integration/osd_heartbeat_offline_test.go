package integration_test

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestHeartbeatJudgesTheProviderRecipe(t *testing.T) {
	r, peers := heartbeatSampleReceipt()
	down, err := judgeHeartbeatCut(r, peers)
	if err != nil || down != 19 {
		t.Fatal("cut:", down, err)
	}
	r.Phase = "exit"
	failure, dead, err := judgeHeartbeatExit(r, down)
	if err != nil || failure.Reporters != 2 || failure.Subtree != "host" || failure.After != 29.000055 || failure.Grace != 20 || dead != 19 || failure.Line != heartbeatClusterLogSample[0] {
		t.Fatal("exit:", failure, dead, err)
	}
	r.Phase, r.Restored, r.Started = "restore", true, true
	if after, err := judgeHeartbeatRestore(r, "uuid-2", down, dead); err != nil || after.UpFrom != 22 {
		t.Fatal("restore:", after, err)
	}

	// Each change breaks one condition.
	cuts := map[string]func(*heartbeatReceipt, *[]int){
		"single network":             func(r *heartbeatReceipt, _ *[]int) { r.ClusterNetwork = false },
		"another phase":              func(r *heartbeatReceipt, _ *[]int) { r.Phase = "exit" },
		"down before":                func(r *heartbeatReceipt, _ *[]int) { r.Before.OSDs[0].Up = 0 },
		"still up":                   func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].Up = 1 },
		"another uuid":               func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].UUID = "other" },
		"down before up":             func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].DownAt = 9 },
		"down_at older than the cut": func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].DownAt = 17 },
		"down_at of the pre-cut map": func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].DownAt = 18 },
		"down_at newer than its map": func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].DownAt = 20 },
		"up_from newer than its map": func(r *heartbeatReceipt, _ *[]int) {
			r.Before.OSDs[2].UpFrom, r.Down.OSDs[2].UpFrom = 18, 18
			r.Before.Epoch = 17
		},
		"peer went down":               func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[1].Up = 0 },
		"peer restarted":               func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[0].UpFrom = 19 },
		"peer marked down in between":  func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[0].DownAt = 19 },
		"unknown peer":                 func(_ *heartbeatReceipt, p *[]int) { *p = []int{0, 3} },
		"map older than down":          func(r *heartbeatReceipt, _ *[]int) { r.Down.Epoch = 18 },
		"no map after the cut":         func(r *heartbeatReceipt, _ *[]int) { r.Down = nil },
		"no cut start":                 func(r *heartbeatReceipt, _ *[]int) { r.CutStartedAt = time.Time{} },
		"down map read before the cut": func(r *heartbeatReceipt, _ *[]int) { r.DownSeenAt = r.CutStartedAt.Add(-time.Second) },
	}
	for name, change := range cuts {
		r, peers := heartbeatSampleReceipt()
		change(&r, &peers)
		if _, err := judgeHeartbeatCut(r, peers); err == nil {
			t.Error("cut accepted:", name)
		}
	}
	replace := func(old, new string) func(*heartbeatReceipt) {
		return func(r *heartbeatReceipt) {
			for i := range r.ClusterLog {
				r.ClusterLog[i] = strings.Replace(r.ClusterLog[i], old, new, 1)
			}
		}
	}
	stamp := func(index int, clock string) func(*heartbeatReceipt) {
		return func(r *heartbeatReceipt) {
			_, rest, _ := strings.Cut(r.ClusterLog[index], " ")
			r.ClusterLog[index] = clock + " " + rest
		}
	}
	exits := map[string]func(*heartbeatReceipt){
		"still running":  func(r *heartbeatReceipt) { r.Exited = false },
		"no rebind line": func(r *heartbeatReceipt) { r.RebindLines = nil },
		"another rebind": func(r *heartbeatReceipt) {
			r.RebindLines = []string{"2026-12-01T07:11:13.008+0000 x -1 rebind public_messenger failed"}
		},
		"unstamped rebind": func(r *heartbeatReceipt) {
			r.RebindLines = []string{"osd.2 19 _committed_osd_maps marked down: rebind cluster_messenger failed"}
		},
		"old rebind": func(r *heartbeatReceipt) {
			r.RebindLines = []string{strings.Replace(heartbeatRebindSample, "2026-12-01T07:11", "2026-12-01T06:11", 1)}
		},
		"rebind after the exit": func(r *heartbeatReceipt) { r.ExitSeenAt = r.DownSeenAt.Add(5 * time.Second) },
		"rebind of an older map": func(r *heartbeatReceipt) {
			r.RebindLines = []string{strings.Replace(heartbeatRebindSample, "osd.2 19", "osd.2 18", 1)}
		},
		"another OSD's rebind": func(r *heartbeatReceipt) {
			r.RebindLines = []string{strings.Replace(heartbeatRebindSample, "osd.2 19", "osd.12 19", 1)}
		},
		"one reporter":               replace("(2 reporters", "(1 reporters"),
		"another level":              replace("different host", "different rack"),
		"before the grace":           replace("after 29.000055", "after 19.5"),
		"shorter grace":              replace("grace 20.000000", "grace 10.000000"),
		"warning record":             replace("cluster [INF] osd.2 failed", "cluster [WRN] osd.2 failed"),
		"another OSD's failure":      replace("osd.2 failed", "osd.12 failed"),
		"old failure, current dead":  stamp(0, "2000-01-01T00:00:00.000000+0000"),
		"failure before the cut":     stamp(0, "2026-12-01T07:10:31.000000+0000"),
		"failure after the down map": stamp(0, "2026-12-01T07:11:03.200000+0000"),
		"unstamped failure":          func(r *heartbeatReceipt) { _, rest, _ := strings.Cut(r.ClusterLog[0], " "); r.ClusterLog[0] = rest },
		"malformed failure stamp":    stamp(0, "2026-12-01 07:11:02"),
		"not still running":          replace("but it is still running", "and it stopped"),
		"old still running":          stamp(2, "2026-11-30T07:11:03.314228+0000"),
		"unstamped still running":    func(r *heartbeatReceipt) { _, rest, _ := strings.Cut(r.ClusterLog[2], " "); r.ClusterLog[2] = rest },
		"dead before the down":       replace("as of e19", "as of e18"),
		"old dead record":            stamp(3, "2026-11-30T07:11:03.314536+0000"),
		"dead after the exit":        stamp(3, "2026-12-01T07:11:15.000000+0000"),
		"no dead record":             replace("marked itself dead", "marked itself out"),
		"unparsable grace value":     func(r *heartbeatReceipt) { r.Grace = "twenty" },
		"no exit read":               func(r *heartbeatReceipt) { r.ExitSeenAt = time.Time{} },
	}
	for name, change := range exits {
		r, _ := heartbeatSampleReceipt()
		r.Phase = "exit"
		change(&r)
		if _, _, err := judgeHeartbeatExit(r, 19); err == nil {
			t.Error("exit accepted:", name)
		}
	}
	// A lengthened grace that the failure outlasted is the MON's own
	// adjustment and is accepted.
	r, _ = heartbeatSampleReceipt()
	r.Phase = "exit"
	replace("grace 20.000000", "grace 25.500000")(&r)
	if _, _, err := judgeHeartbeatExit(r, 19); err != nil {
		t.Error("an adjusted grace was refused:", err)
	}
	// A failure record of an earlier event beside this cut's is another
	// event's and is left out: the cut's own record decides.
	r, _ = heartbeatSampleReceipt()
	r.Phase = "exit"
	old := strings.Replace(strings.Replace(heartbeatClusterLogSample[0], "2026-12-01T07:11:02", "2026-12-01T06:00:02", 1), "(2 reporters", "(1 reporters", 1)
	r.ClusterLog = append([]string{old}, r.ClusterLog...)
	if f, _, err := judgeHeartbeatExit(r, 19); err != nil || f.Reporters != 2 {
		t.Error("an earlier record outside the window decided the verdict:", f, err)
	}
	restores := map[string]func(*heartbeatReceipt){
		"not restored":           func(r *heartbeatReceipt) { r.Restored = false },
		"not started":            func(r *heartbeatReceipt) { r.Started = false },
		"still down":             func(r *heartbeatReceipt) { r.After.OSDs[2].Up = 0 },
		"another uuid":           func(r *heartbeatReceipt) { r.After.OSDs[2].UUID = "other" },
		"up from the down":       func(r *heartbeatReceipt) { r.After.OSDs[2].UpFrom = 19 },
		"up_from newer than map": func(r *heartbeatReceipt) { r.After.OSDs[2].UpFrom = 24 },
		"down again in between":  func(r *heartbeatReceipt) { r.After.OSDs[2].DownAt = 21 },
		"no map":                 func(r *heartbeatReceipt) { r.After = nil },
	}
	for name, change := range restores {
		r, _ := heartbeatSampleReceipt()
		r.Phase, r.Restored, r.Started = "restore", true, true
		change(&r)
		if _, err := judgeHeartbeatRestore(r, "uuid-2", 19, 19); err == nil {
			t.Error("restore accepted:", name)
		}
	}
	r, _ = heartbeatSampleReceipt()
	r.Phase, r.Restored, r.Started = "restore", true, true
	if _, err := judgeHeartbeatRestore(r, "uuid-2", 19, 22); err == nil {
		t.Error("restore accepted: up from the epoch it marked itself dead as of")
	}
	// The last record in the window wins when an OSD is marked down twice.
	w := heartbeatWindow{from: r.CutStartedAt, until: r.ExitSeenAt}
	twice := append(slices.Clone(heartbeatClusterLogSample),
		strings.Replace(strings.Replace(heartbeatClusterLogSample[0], "after 29.000055", "after 41.5", 1), "07:11:02.216817", "07:11:02.900000", 1),
		strings.Replace(strings.Replace(heartbeatClusterLogSample[3], "e19", "e21", 1), "07:11:03.314536", "07:11:04.000000", 1))
	if f, _, err := parseHeartbeatFailure(twice, 2, w); err != nil || f.After != 41.5 {
		t.Error("last failure record:", f, err)
	}
	if e, _, _, err := parseHeartbeatDead(twice, 2, w); err != nil || e != 21 {
		t.Error("last dead record:", e, err)
	}
}
