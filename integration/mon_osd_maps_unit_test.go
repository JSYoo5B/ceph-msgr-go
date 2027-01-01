package integration_test

import (
	"testing"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

func TestMonMapReplyBinding(t *testing.T) {
	one := []cephmaps.OSDBlob{{Epoch: 7}}
	full := osd.MapBatch{FullMaps: one}
	inc := osd.MapBatch{IncrementalMaps: one}
	both := osd.MapBatch{FullMaps: one, IncrementalMaps: one}
	f := osd.MapRequest{FullFirst: 7, FullLast: 7}
	i := osd.MapRequest{IncrementalFirst: 7, IncrementalLast: 7}
	if !exactMonMapReply(f, full) || !exactMonMapReply(i, inc) {
		t.Fatal("valid replies refused")
	}
	if exactMonMapReply(f, inc) || exactMonMapReply(i, full) || exactMonMapReply(f, both) || exactMonMapReply(i, both) {
		t.Fatal("wrong map kind accepted")
	}
	one[0].Epoch++
	if exactMonMapReply(i, inc) || exactMonMapReply(f, full) {
		t.Fatal("wrong epoch accepted")
	}
	full.OldestMap = 2
	if !trimmedMonMapReply(osd.MapBatch{OldestMap: 2}) || trimmedMonMapReply(full) || trimmedMonMapReply(osd.MapBatch{OldestMap: 1}) {
		t.Fatal("trim requires a retained boundary and no fallback")
	}
}
