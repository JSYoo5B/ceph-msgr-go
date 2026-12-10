package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"testing"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// TestImplementedOSDOpcodesHavePublicRoutes binds the implemented entries of
// the pinned opcode catalog (internal/proto/osd tentacleOpcodes, enforced against
// osdproto.SupportedOperation there) to the public API: every opcode the encoder
// admits is an exported OSDOpcode or is sent by exactly one dedicated method,
// and no exported OSDOpcode names an opcode the encoder refuses. An opcode
// implemented only internally, or exported without an encoder, fails here.
func TestImplementedOSDOpcodesHavePublicRoutes(t *testing.T) {
	exported := []OSDOpcode{
		OSDRead, OSDStat, OSDWrite, OSDWriteFull, OSDWriteSame, OSDCopyFrom, OSDCopyFrom2,
		OSDSetRedirect, OSDUnsetManifest, OSDIsdirty, OSDUndirty, OSDAppend, OSDTruncate,
		OSDZero, OSDCreate, OSDDelete, OSDAssertVersion, OSDCompareExtent,
		OSDCacheFlush, OSDCacheTryFlush, OSDCacheEvict, OSDCachePin, OSDCacheUnpin,
		OSDSetChunk, OSDTierPromote, OSDTierFlush, OSDTierEvict,
		OSDSetAllocHint, OSDCall, OSDChecksum, OSDMapExt, OSDSparseRead,
		OSDGetOmapKeys, OSDGetOmapValues, OSDGetOmapHeader, OSDGetOmapValuesByKeys,
		OSDCompareOmap, OSDSetOmapValues, OSDSetOmapHeader, OSDClearOmap,
		OSDRemoveOmapKeys, OSDRemoveOmapKeyRange,
		OSDGetXattr, OSDGetXattrs, OSDCompareXattr, OSDSetXattr, OSDRemoveXattr,
		OSDRollback, OSDListSnapshots, OSDListWatchers,
		OSDWatchOperation, OSDNotifyOperation, OSDNotifyAckOperation,
	}
	// PG operations have no OSDOpcode: ListPG sends PGNLS, or PGNLS_FILTER
	// with a filter, and ListInconsistent sends SCRUBLS.
	methods := map[uint16]string{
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
