package mgr

import (
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestMgrDaemonClientEncodersRefuseContentAndLimits(t *testing.T) {
	if _, err := EncodeMgrDaemonReport(cephmgr.MgrDaemonReport{MetricReport: &cephmgr.MgrMetricPayload{Type: MgrMetricMDS, Payload: []byte{1, 1, 9, 0, 0, 0}}}, 0); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("short metric payload", err)
	}
	if _, err := EncodeMgrDaemonReport(cephmgr.MgrDaemonReport{MetricReport: &cephmgr.MgrMetricPayload{Type: 2, Payload: []byte{1, 1, 0, 0, 0, 0}}}, 0); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("unknown metric type", err)
	}
	if _, err := EncodeMgrDaemonReport(cephmgr.MgrDaemonReport{OSDPerfMetricReports: []cephmgr.MgrOpaqueEntry{{Key: []byte{1}, Value: []byte{1, 1, 0, 0, 0, 0}}}}, 0); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("raw entry", err)
	}
	if _, err := EncodeMgrDaemonOpen("a", "", make([]byte, 1024), nil, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("open limit", err)
	}
}

func TestMgrCounterSchemaCloneIsIndependent(t *testing.T) {
	var schema MgrCounterSchema
	if _, err := schema.Apply(cephmgr.MgrDaemonReport{Declare: []cephmgr.MgrPerfCounterType{{Path: "a", Type: 2}}, Packed: packed(1)}, 0); err != nil {
		t.Fatal(err)
	}
	next := schema.Clone()
	if _, err := next.Apply(cephmgr.MgrDaemonReport{Declare: []cephmgr.MgrPerfCounterType{{Path: "b", Type: 2}}, Packed: packed(1, 2)}, 0); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(schema.Declared(), []string{"a"}) || !reflect.DeepEqual(next.Declared(), []string{"a", "b"}) {
		t.Fatal(schema.Declared(), next.Declared())
	}
	if _, err := schema.Apply(cephmgr.MgrDaemonReport{Declare: []cephmgr.MgrPerfCounterType{{Path: "b", Type: MgrPerfCounterLongRunAvg}}, Packed: packed(1, 2, 3, 4)}, 0); err != nil {
		t.Fatal("original inherited clone type", err)
	}
	if _, err := next.Apply(cephmgr.MgrDaemonReport{Packed: packed(1, 2)}, 0); err != nil {
		t.Fatal("clone lost type", err)
	}
}

func TestLargeMetricStructuresRespectFrameLimit(t *testing.T) {
	const limit = 64 << 20
	var metric, limits wire.Encoder
	metric.Struct(1, 1, make([]byte, 17<<20))
	report := cephmgr.MgrDaemonReport{MetricReport: &cephmgr.MgrMetricPayload{Type: MgrMetricOSD, Payload: metric.Data}}
	if _, err := EncodeMgrDaemonReport(report, 0); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("default report limit", err)
	}
	m, err := EncodeMgrDaemonReport(report, limit)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeMgrDaemonReport(m, limit)
	if err != nil || !reflect.DeepEqual(decoded.MetricReport, report.MetricReport) {
		t.Fatal("metric report", err)
	}
	limits.U32(1)
	limits.Raw(metric.Data)
	config := cephmgr.MgrConfigureData{OSDPerfMetricQueries: []cephmgr.MgrOpaqueEntry{{Key: []byte{1, 1, 0, 0, 0, 0}, Value: limits.Data}}}
	if _, err := EncodeMgrConfigure(config, 0, 0); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("default configure limit", err)
	}
	if _, err := EncodeMgrConfigure(config, 0, limit); err != nil {
		t.Fatal(err)
	}
}

func TestCounterReportLimitAndPathOwnership(t *testing.T) {
	var schema MgrCounterSchema
	report := cephmgr.MgrDaemonReport{Declare: []cephmgr.MgrPerfCounterType{{Path: "b"}, {Path: "a"}}, Packed: packed(2, 3)}
	limit := uint32(len(report.Packed))
	if _, err := schema.Apply(report, limit-1); !errors.Is(err, wire.ErrLimit) || !errors.Is(err, cephmgr.ErrMgrCounterSchema) || len(schema.Declared()) != 0 {
		t.Fatal("packed limit", err, schema.Declared())
	}
	if _, err := schema.Apply(report, limit); err != nil {
		t.Fatal(err)
	}
	schema.Declared()[0] = "modified"
	values, err := schema.Apply(cephmgr.MgrDaemonReport{Packed: packed(4, 5)}, limit)
	if err != nil || len(values) != 2 || values[0].Path != "a" || values[0].Value != 4 || values[1].Path != "b" || values[1].Value != 5 {
		t.Fatal(values, err)
	}
}
