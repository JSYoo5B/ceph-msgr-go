package osd

import (
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Check both directions so a newly added field cannot silently fall back
// to raw delivery or be omitted from the exactly-one-field check.
func TestClusterKindCoverage(t *testing.T) {
	inbound, outbound := reflect.TypeFor[ClusterMessage](), reflect.TypeFor[ClusterOutbound]()
	if len(clusterByType) != len(clusterKinds) {
		t.Fatal("duplicate message code")
	}
	for _, kind := range clusterKinds {
		if kind.code == ceph.OSDMapMessage || kind.decode == nil || kind.encode == nil {
			t.Fatal("invalid codec", kind.code)
		}
		if _, err := decodeOSDCluster(4096)(nil, messenger.LinkIdentity{}, message.Message{Type: kind.code}); err == nil {
			t.Errorf("type %d passed through raw", kind.code)
		}
	}
	for i := range inbound.NumField() {
		f := inbound.Field(i)
		if !f.IsExported() || f.Type.Kind() != reflect.Pointer || f.Name == "OSDMap" {
			continue
		}
		if other, ok := outbound.FieldByName(f.Name); !ok || other.Type != f.Type {
			t.Errorf("missing outbound field %s", f.Name)
		}
	}
	for i := range outbound.NumField() {
		f := outbound.Field(i)
		if f.Name == "Raw" || f.Name == "MapShare" {
			continue
		}
		var out ClusterOutbound
		ptr := reflect.New(f.Type.Elem())
		reflect.ValueOf(&out).Elem().Field(i).Set(ptr)
		matches := 0
		for _, kind := range clusterKinds {
			if v := kind.value(&out); v != nil {
				matches++
				var in ClusterMessage
				field := reflect.ValueOf(&in).Elem().FieldByName(f.Name)
				if v != ptr.Interface() || !field.IsValid() || !kind.assign(&in, v) || field.Interface() != v {
					t.Errorf("wrong delivery of %s", f.Name)
				}
			}
		}
		if _, err := out.encode(0, 4096); err != nil && strings.Contains(err.Error(), "exactly one field") {
			t.Errorf("encoder omitted %s", f.Name)
		}
		if matches != 1 {
			t.Errorf("%s has %d codecs", f.Name, matches)
		}
	}
}
