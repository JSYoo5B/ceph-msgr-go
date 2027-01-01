package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// SparseRead reads allocated ranges and their bytes from an explicitly
// targeted replicated-pool object: the head, or at ReadSnapshot the clone (or
// head) the OSD resolves for that snapshot. Only fadvise cache hints are
// accepted as operation flags; there is no write context or implicit
// whole-object range. Length must be positive and bounded. Allocation
// granularity depends on the backing object store.
//
// It may be standalone, or combined only with further SparseRead and
// Read operations (the native librbd object read) in a request to the
// replicated primary at the head or at ReadSnapshot, without FAILOK, extent
// truncate fields or resubmission. With BalanceReads or LocalizeReads, as
// librbd sends it under its replica-read policy, the same compound may target
// any acting replica the caller chooses. At a snapshot every operation reads
// the clone (or head) the OSD resolves; an object absent at that snapshot
// fails the whole vector with -ENOENT before any operation runs. A replica
// answers -EAGAIN, also before any operation runs, while the object's head
// has a write newer than the replica's committed point, at a snapshot too;
// the client neither redirects nor repeats it. Decoded compound results
// appear only after the whole reply validates; on a negative aggregate they
// cover the completed prefix. Length reports the returned byte count locally
// and the requested length on a proxied read. Use len(SparseRead.Data) for
// the byte count. Past EOF the map and bytes are empty. A
// failed operation carries no output. The local budget neither caps server
// work nor truncates output: output over budget fails the session. Guards in
// compounds with MAPEXT, ISDIRTY or UNDIRTY are unsupported. A single
// SPARSE_READ can target an erasure-coded pool. See Placement for
// restrictions on mixed output vectors.
const SparseRead Opcode = Opcode(ceph.OSDOpSparseRead)

// SparseReadInput bounds accepted encoded output, including eight bytes of
// counts and sixteen bytes per extent. It is not sent to the server.
type SparseReadInput struct{ MaxOutputBytes uint32 }

func publicSparseRead(data []byte) cephosd.SparseReadResult {
	decoded, err := osdproto.DecodeSparseRead(data)
	if err != nil {
		return cephosd.SparseReadResult{}
	}
	return decoded
}
