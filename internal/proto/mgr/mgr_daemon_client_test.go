package mgr

import (
	"errors"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestMgrDaemonClientEncodersMatchNativeBytes re-encodes the native MMgrOpen
// of a non-service daemon and native MMgrReports (declarations, a second
// report, a fully populated one, and one carrying an MDS metric payload)
// from their decoded values and compares the bytes with the native
// encodings (testdata/mgr-messages-native-provenance.json).
func TestMgrDaemonClientEncodersMatchNativeBytes(t *testing.T) {
	vectors := mgrMessageVectors(t)
	native := nativeMgrMessage(t, vectors, "open-osd")
	open, err := DecodeMgrDaemonOpen(native, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	got, err := EncodeMgrDaemonOpen(open.DaemonName, open.Config, open.ConfigDefaults, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	sameMessage(t, "open-osd", got, native)
	for _, name := range []string{"report-declare", "report-second", "report-populated", "report-mds-metric"} {
		native := nativeMgrMessage(t, vectors, name)
		r, err := DecodeMgrDaemonReport(native, 1<<20)
		if err != nil {
			t.Fatal(name, err)
		}
		got, err := EncodeMgrDaemonReport(r, 1<<20)
		if err != nil {
			t.Fatal(name, err)
		}
		sameMessage(t, name, got, native)
	}
}

func TestMgrDaemonClientEncodersRefuseContentAndLimits(t *testing.T) {
	if _, err := EncodeMgrDaemonReport(cephmgr.MgrDaemonReport{MetricReport: &cephmgr.MgrMetricPayload{Type: MgrMetricMDS, Payload: []byte{1, 1, 9, 0, 0, 0}}}, 0); !errors.Is(err, codec.ErrDaemonClientContent) {
		t.Fatal("short metric payload", err)
	}
	if _, err := EncodeMgrDaemonReport(cephmgr.MgrDaemonReport{MetricReport: &cephmgr.MgrMetricPayload{Type: 2, Payload: []byte{1, 1, 0, 0, 0, 0}}}, 0); !errors.Is(err, codec.ErrDaemonClientContent) {
		t.Fatal("unknown metric type", err)
	}
	if _, err := EncodeMgrDaemonReport(cephmgr.MgrDaemonReport{OSDPerfMetricReports: []cephmgr.MgrOpaqueEntry{{Key: []byte{1}, Value: []byte{1, 1, 0, 0, 0, 0}}}}, 0); !errors.Is(err, codec.ErrDaemonClientContent) {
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
