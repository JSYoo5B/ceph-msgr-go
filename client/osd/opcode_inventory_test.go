package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"testing"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// TestImplementedOSDOpcodesHavePublicRoutes binds the implemented entries of
// the pinned opcode catalog (internal/proto/osd tentacleOpcodes, enforced against
// osdproto.SupportedOperation there) to the public API: every client opcode the encoder
// admits is an exported Opcode or is sent by exactly one dedicated method,
// and no exported Opcode names an opcode the encoder refuses. An opcode
// implemented only internally, or exported without an encoder, fails here.
func TestImplementedOSDOpcodesHavePublicRoutes(t *testing.T) {
	exported := []Opcode{
		Read, Stat, Write, WriteFull, WriteSame, CopyFrom, CopyFrom2,
		SetRedirect, UnsetManifest, Isdirty, Undirty, Append, Truncate,
		Zero, Create, Delete, AssertVersion, CompareExtent,
		CacheFlush, CacheTryFlush, CacheEvict, CachePin, CacheUnpin,
		SetChunk, TierPromote, TierFlush, TierEvict,
		SetAllocHint, Call, Checksum, MapExt, SparseRead,
		GetOmapKeys, GetOmapValues, GetOmapHeader, GetOmapValuesByKeys,
		CompareOmap, SetOmapValues, SetOmapHeader, ClearOmap,
		RemoveOmapKeys, RemoveOmapKeyRange,
		GetXattr, GetXattrs, CompareXattr, SetXattr, RemoveXattr,
		Rollback, ListSnapshots, ListWatchers,
		WatchOperation, NotifyOperation, NotifyAckOperation,
	}
	// PG operations have no Opcode: ListPG sends PGNLS, or PGNLS_FILTER
	// with a filter, and ListInconsistent sends SCRUBLS.
	methods := map[uint16]string{
		osdproto.OpCopyGet:    "daemon/osd.ObjectRequest.CopyGet",
		ceph.OSDOpPGNLS:       "ListPG",
		ceph.OSDOpPGNLSFilter: "ListPG with OSDPGListRequest.Filter",
		ceph.OSDOpScrubList:   "ListInconsistent",
	}
	routes := map[uint16]string{}
	for _, code := range exported {
		if routes[uint16(code)] != "" {
			t.Fatalf("opcode %#x exported twice", uint16(code))
		}
		routes[uint16(code)] = "OSDOpcode"
	}
	for code, method := range methods {
		if routes[code] != "" {
			t.Fatalf("opcode %#x has both an OSDOpcode and %s", code, method)
		}
		routes[code] = method
	}
	for code := 0; code <= 0xffff; code++ {
		route := routes[uint16(code)]
		if supported := osdproto.SupportedOperation(uint16(code)); supported != (route != "") {
			t.Errorf("opcode %#x: encoder admits %v, public route %q", code, supported, route)
		}
	}
}

//spec:unit OSD daemon outgoing object operations
func TestClientRejectsDaemonCopyGet(t *testing.T) {
	if err := preflightConnection().checkOptions(Request{Operations: []Operation{{Code: Opcode(osdproto.OpCopyGet)}}}); err == nil {
		t.Fatal("COPY_GET admitted on client connection")
	}
}
