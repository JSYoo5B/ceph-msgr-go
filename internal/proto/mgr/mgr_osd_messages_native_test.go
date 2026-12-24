package mgr

import (
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The MGR messages an OSD sends, encoded by Go and compared with the native
// MgrClient-shaped vectors of mgr-messages-native-provenance.json, which
// fresh native objects produced through the canonical Message::encode.

func TestMgrOSDOpenMatchesNative(t *testing.T) {
	native := nativeMgrMessage(t, mgrMessageVectors(t), "open-osd")
	open, err := DecodeMgrDaemonOpen(native, 1<<20)
	if err != nil || open.ServiceDaemon || open.ServiceName != "" {
		t.Fatal("native OSD open", open, err)
	}
	got, err := EncodeMgrDaemonOpen(open.DaemonName, "", open.Config, open.ConfigDefaults, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	sameMessage(t, "open-osd", got, native)
	if _, err := EncodeMgrDaemonOpen(open.DaemonName, "", open.Config, open.ConfigDefaults, uint32(len(native.Front)-1)); err == nil {
		t.Fatal("open over the frame limit encoded")
	}
}

func TestMgrDaemonReportMatchesNative(t *testing.T) {
	vectors := mgrMessageVectors(t)
	for _, name := range []string{"report-declare", "report-second", "report-populated", "report-mds-metric"} {
		native := nativeMgrMessage(t, vectors, name)
		report, err := DecodeMgrDaemonReport(native, 1<<20)
		if err != nil {
			t.Fatal(name, err)
		}
		got, err := EncodeMgrDaemonReport(report, 1<<20)
		if err != nil {
			t.Fatal(name, err)
		}
		sameMessage(t, name, got, native)
	}
	report, _ := DecodeMgrDaemonReport(nativeMgrMessage(t, vectors, "report-populated"), 1<<20)
	if len(report.OSDPerfMetricReports) == 0 {
		t.Fatal("populated report carries no OSD performance metrics")
	}
	bad := report
	bad.OSDPerfMetricReports = []cephmgr.MgrOpaqueEntry{{Key: report.OSDPerfMetricReports[0].Key, Value: []byte{1, 1, 9, 0, 0, 0}}}
	if _, err := EncodeMgrDaemonReport(bad, 1<<20); err == nil {
		t.Fatal("truncated metric report entry encoded")
	}
	bad = report
	bad.MetricReport = &cephmgr.MgrMetricPayload{Type: 7, Payload: []byte{1, 1, 0, 0, 0, 0}}
	if _, err := EncodeMgrDaemonReport(bad, 1<<20); err == nil {
		t.Fatal("unknown metric payload type encoded")
	}
}

// splitPGStats takes a native MPGStats front apart into the raw structures
// EncodePGStatsRaw accepts.
func splitPGStats(t *testing.T, front []byte) cephmgr.PGStatsData {
	t.Helper()
	d := wire.NewDecoder(front)
	var s cephmgr.PGStatsData
	s.PaxosVersion = codec.DecodePaxos(d)
	copy(s.FSID[:], d.Raw(16))
	s.OSDStat = codec.RawStructure(d, osdStatVersion)
	for n := d.U32(); n > 0 && d.Err() == nil; n-- {
		pg := osd.DecodePGID(d)
		s.PGs = append(s.PGs, cephmgr.RawPGStat{PG: pg, Stat: codec.RawStructure(d, osd.PGStatVersion)})
	}
	s.Epoch = d.U32()
	if stamp := codec.DecodeUTime(d); stamp != (ceph.UTime{}) {
		t.Fatal("native stamp is not zero", stamp)
	}
	for n := d.U32(); n > 0 && d.Err() == nil; n-- {
		pool := int64(d.U64())
		s.PoolStats = append(s.PoolStats, cephmgr.RawPoolStatfs{Pool: pool, Statfs: codec.RawStructure(d, storeStatfsVersion)})
	}
	if err := d.Done(); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPGStatsRawMatchesNative(t *testing.T) {
	native := nativeMgrMessage(t, mgrMessageVectors(t), "pgstats")
	s := splitPGStats(t, native.Front)
	if len(s.PGs) == 0 || len(s.PoolStats) == 0 {
		t.Fatal("native vector has no PG or pool statistics")
	}
	got, err := EncodePGStatsRaw(s, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	sameMessage(t, "pgstats", got, native)
	if _, err := DecodePGStats(got, 1<<20); err != nil {
		t.Fatal("Go-encoded MPGStats does not decode", err)
	}
	for name, mutate := range map[string]func(*cephmgr.PGStatsData){
		"truncated osd_stat": func(s *cephmgr.PGStatsData) { s.OSDStat = s.OSDStat[:len(s.OSDStat)-1] },
		"osd_stat compat":    func(s *cephmgr.PGStatsData) { s.OSDStat = append([]byte{15, 15}, s.OSDStat[2:]...) },
		"pg_stat v31":        func(s *cephmgr.PGStatsData) { s.PGs[0].Stat = append([]byte{31}, s.PGs[0].Stat[1:]...) },
		"pg_stat trailing":   func(s *cephmgr.PGStatsData) { s.PGs[0].Stat = append(append([]byte(nil), s.PGs[0].Stat...), 0) },
		"duplicate PG":       func(s *cephmgr.PGStatsData) { s.PGs = append(s.PGs, s.PGs[len(s.PGs)-1]) },
		"pool order": func(s *cephmgr.PGStatsData) {
			s.PoolStats = append(s.PoolStats, cephmgr.RawPoolStatfs{Pool: -1, Statfs: s.PoolStats[0].Statfs})
		},
		"statfs truncated": func(s *cephmgr.PGStatsData) { s.PoolStats[0].Statfs = s.PoolStats[0].Statfs[:3] },
	} {
		bad := splitPGStats(t, native.Front)
		mutate(&bad)
		if _, err := EncodePGStatsRaw(bad, 1<<20); err == nil {
			t.Fatal(name, "encoded")
		}
	}
	if _, err := EncodePGStatsRaw(s, uint32(len(native.Front)-1)); err == nil {
		t.Fatal("MPGStats over the frame limit encoded")
	}
}

func TestPGStatVersionAdmission(t *testing.T) {
	for _, dir := range []string{"", "umbrella/"} {
		data, err := os.ReadFile("../osd/testdata/" + dir + "osd-versions-native-provenance.json")
		if err != nil {
			t.Fatal(err)
		}
		var p struct{ Fixtures map[string]string }
		if err := json.Unmarshal(data, &p); err != nil {
			t.Fatal(err)
		}
		raw := prototest.Hex(t, p.Fixtures["stats"])
		d := wire.NewDecoder(raw)
		got := decodePGStat(d)
		if dir == "" {
			if d.Done() != nil || got.ReportedEpoch != 31 {
				t.Fatalf("reference statistics: %+v %v", got, d.Done())
			}
		} else if !errors.Is(d.Err(), wire.ErrVersion) {
			t.Fatal("pg_stat_t 31 admission", d.Err())
		}
	}
}
