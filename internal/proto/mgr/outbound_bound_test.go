package mgr

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/internal/alloctest"

	"strconv"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestMonMgrReportFrameSizeIsExact: the early bound is the encoded frame's
// size, so it neither admits an oversized report nor refuses one that fits.
func TestMonMgrReportFrameSizeIsExact(t *testing.T) {
	v := mgrReportVectors(t)
	digest := prototest.Hex(t, v["digest-a"].Bytes)
	for name, r := range map[string]cephmgr.MonMgrReport{
		"populated": nativePopulatedReport(prototest.Hex(t, v["service-map"].Bytes), digest),
		"plain":     {Digest: prototest.Hex(t, v["digest-empty"].Bytes)},
		"details":   {Digest: digest, HealthChecks: []cephmgr.HealthCheck{{Code: "A", Detail: []string{"", "x", strings.Repeat("y", 300)}}}},
	} {
		m, err := EncodeMonMgrReport(r, 1<<20)
		if err != nil {
			t.Fatal(name, err)
		}
		if got, want := MonMgrReportFrameSize(r), uint64(len(m.Front)+len(m.Data)+41); got != want {
			t.Errorf("%s: bound %d, frame %d", name, got, want)
		}
		if _, err := EncodeMonMgrReport(r, uint32(MonMgrReportFrameSize(r))); err != nil {
			t.Errorf("%s: a report of exactly the limit was refused: %v", name, err)
		}
		if _, err := EncodeMonMgrReport(r, uint32(MonMgrReportFrameSize(r))-1); !errors.Is(err, wire.ErrLimit) {
			t.Errorf("%s: a report one byte over the limit: %v", name, err)
		}
	}
}

// TestOversizedReportIsRefusedBeforeCopying: an 8 MiB health summary,
// detail line or progress message under a 4 KiB limit is refused as
// wire.ErrLimit without copying it. Encoding first and checking after
// allocated about three times the payload per call.
func TestOversizedReportIsRefusedBeforeCopying(t *testing.T) {
	v := mgrReportVectors(t)
	digest := prototest.Hex(t, v["digest-empty"].Bytes)
	big := strings.Repeat("x", 8<<20)
	for name, r := range map[string]cephmgr.MonMgrReport{
		"summary":  {Digest: digest, HealthChecks: []cephmgr.HealthCheck{{Code: "A", Summary: big}}},
		"detail":   {Digest: digest, HealthChecks: []cephmgr.HealthCheck{{Code: "A", Detail: []string{big}}}},
		"progress": {Digest: digest, Progress: []cephmgr.ProgressEvent{{ID: "p", Message: big}}},
		"entries":  {Digest: digest, HealthChecks: make([]cephmgr.HealthCheck, 1<<16)},
	} {
		var err error
		bytes := alloctest.Bytes(10, func() { _, err = EncodeMonMgrReport(r, 4096) })
		if !errors.Is(err, wire.ErrLimit) {
			t.Fatal(name, err)
		}
		if bytes > 16<<10 {
			t.Errorf("%s: refusing allocated %d bytes per call", name, bytes)
		}
	}
}

// TestCallerContentIsBoundedBeforeCopying walks the field list of the
// other caller-supplied encoders of the MGR roles: MMgrConfigure
// (Peer.Configure), the CLIENT service registration messages
// (mgrservice.Open, UpdateMetadata, Report) and the command replies
// (PeerCommand.Reply). Each collection gets far more minimal elements,
// and each byte field far more bytes, than its frame bound admits; every
// row must be refused within 64 KiB of allocation per call, so a field the
// preflight does not count fails its row. The report encoder's rows are
// TestOversizedReportIsRefusedBeforeCopying and the daemon/mgr table.
func TestCallerContentIsBoundedBeforeCopying(t *testing.T) {
	big := make([]byte, 8<<20)
	var raw wire.Encoder
	raw.Struct(1, 1, big)
	value := strings.Repeat("v", MaxServiceStringBytes)
	full := make(map[string]string, MaxServiceMapEntries)
	for i := range MaxServiceMapEntries {
		full[strings.Repeat("k", 1+i%200)+string(rune('a'+i%26))+strconv.Itoa(i)] = value
	}
	empty, bigText := make([]cephmgr.MgrOpaqueEntry, 1<<16), string(big)
	rows := []struct {
		field string
		call  func() error
	}{
		{"daemon metric payload", func() error {
			_, err := EncodeMgrDaemonReport(cephmgr.MgrDaemonReport{MetricReport: &cephmgr.MgrMetricPayload{Type: MgrMetricOSD, Payload: raw.Data}}, 4096)
			return err
		}},
		{"PG stats", func() error {
			_, err := EncodePGStatsRaw(cephmgr.PGStatsData{OSDStat: raw.Data}, 4096)
			return err
		}},
		{"OSD superblock", func() error {
			_, err := osd.EncodeOSDBoot(cephosd.OSDBoot{Superblock: raw.Data}, 4096)
			return err
		}},
		{"configure OSDPerfMetricQueries (empty entries)", func() error {
			_, err := EncodeMgrConfigure(cephmgr.MgrConfigureData{OSDPerfMetricQueries: empty}, 0, 4096)
			return err
		}},
		{"configure OSDPerfMetricQueries[].Key", func() error {
			_, err := EncodeMgrConfigure(cephmgr.MgrConfigureData{OSDPerfMetricQueries: []cephmgr.MgrOpaqueEntry{{Key: big}}}, 0, 4096)
			return err
		}},
		{"configure OSDPerfMetricQueries[].Value", func() error {
			_, err := EncodeMgrConfigure(cephmgr.MgrConfigureData{OSDPerfMetricQueries: []cephmgr.MgrOpaqueEntry{{Value: big}}}, 0, 4096)
			return err
		}},
		{"configure MetricConfig.Payload", func() error {
			_, err := EncodeMgrConfigure(cephmgr.MgrConfigureData{MetricConfig: &cephmgr.MgrMetricPayload{Type: MgrMetricOSD, Payload: big}}, 0, 4096)
			return err
		}},
		{"open metadata", func() error { _, err := MgrOpen("svc", "d", full, nil); return err }},
		{"open status", func() error { _, err := MgrOpen("svc", "d", nil, full); return err }},
		{"update metadata", func() error { _, err := MgrUpdate("svc", "d", full); return err }},
		{"report status", func() error { _, err := MgrReport("svc", "d", full, nil); return err }},
		{"report task status", func() error { _, err := MgrReport("svc", "d", nil, full); return err }},
		{"command reply status", func() error {
			_, err := command.CommandReplyFor(ceph.MgrCommandMessage, 1, ceph.Result{Code: 0, Message: bigText, Data: nil}, 4096)
			return err
		}},
		{"command reply output", func() error {
			_, err := command.CommandReplyFor(ceph.TellCommandMessage, 1, ceph.Result{Code: 0, Message: "", Data: big}, 4096)
			return err
		}},
	}
	for _, r := range rows {
		var err error
		bytes := alloctest.Bytes(10, func() { err = r.call() })
		if !errors.Is(err, wire.ErrLimit) && !errors.Is(err, ErrServiceRegistration) {
			t.Errorf("%s: %v", r.field, err)
		}
		if bytes > 64<<10 {
			t.Errorf("%s: refusing allocated %d bytes per call", r.field, bytes)
		}
		t.Logf("%s: refused with %d bytes per call", r.field, bytes)
	}
	// An MDS configuration a peer without SERVER_PACIFIC gets as absent
	// does not count against the front.
	if _, err := EncodeMgrConfigure(cephmgr.MgrConfigureData{MetricConfig: &cephmgr.MgrMetricPayload{Type: MgrMetricMDS, Payload: big}}, 0, 4096); err != nil {
		t.Fatal("absent MDS configuration", err)
	}
}
