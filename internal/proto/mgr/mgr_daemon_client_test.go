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
	if _, err := EncodeMgrDaemonOpen("a", make([]byte, 1024), nil, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("open limit", err)
	}
}

func TestMgrCounterSchemaCloneIsIndependent(t *testing.T) {
	packed := func(values ...uint64) []byte {
		e := wire.Encoder{}
		p := wire.Encoder{}
		for _, v := range values {
			p.U64(v)
		}
		e.Struct(1, 1, p.Data)
		return e.Data
	}
	var schema MgrCounterSchema
	if _, err := schema.Apply(cephmgr.MgrDaemonReport{Declare: []cephmgr.MgrPerfCounterType{{Path: "a", Type: 2}}, Packed: packed(1)}); err != nil {
		t.Fatal(err)
	}
	next := schema.Clone()
	if _, err := next.Apply(cephmgr.MgrDaemonReport{Declare: []cephmgr.MgrPerfCounterType{{Path: "b", Type: 2}}, Packed: packed(1, 2)}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(schema.Declared(), []string{"a"}) || !reflect.DeepEqual(next.Declared(), []string{"a", "b"}) {
		t.Fatal(schema.Declared(), next.Declared())
	}
}
