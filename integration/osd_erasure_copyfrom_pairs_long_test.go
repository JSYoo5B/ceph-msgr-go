package integration_test

import (
	"fmt"
	"testing"
)

// erasureCopyPair is one pair of owned optimized isa widths for EC-to-EC
// COPY_FROM: the source pool in slot 1, the destination pool in slot 2 and
// the OSD fixture topology that hosts both.
type erasureCopyPair struct {
	source, dest erasureWidth
	topology     string
}

func (p erasureCopyPair) String() string { return fmt.Sprintf("%s onto %s", p.source, p.dest) }

var (
	// erasurePairK2M2ToK3M1 copies from a stripe of two data chunks onto
	// one of three, whose rounded copy-get max (36864) is no multiple of
	// the source stripe.
	erasurePairK2M2ToK3M1 = erasureCopyPair{source: erasureK2M2, dest: erasureK3M1, topology: "4"}
	// erasurePairK3M1ToK2M2 is the reverse: every copy-get is the 32 KiB
	// limit, a multiple of the destination stripe, and the second chunk
	// starts inside a stripe of the source (12288 bytes).
	erasurePairK3M1ToK2M2 = erasureCopyPair{source: erasureK3M1, dest: erasureK2M2, topology: "4"}
	// erasurePairK4M2ToK3M1 puts a source of six shards on every OSD of the
	// six-OSD topology and a destination of four shards on four of them.
	erasurePairK4M2ToK3M1 = erasureCopyPair{source: erasureK4M2, dest: erasureK3M1, topology: "6"}
)

// The baseline cells of
// TestCephOSDErasureOptimizedCopyFromErasureToErasureIntegration from an owned
// optimized isa
// k=3,m=1 source onto an owned optimized isa k=2,m=2 destination on the
// four-OSD topology. The destination stripe (8192 bytes) leaves the lowered
// 32 KiB limit as it is, so every copy-get asserts a max of 32768, and the
// second copy-get starts at 32768, inside the source's third stripe of 12288
// bytes: the source primary reads that extent from its three data shards
// (do_copy_get on an erasure-coded source, src/osd/PrimaryLogPG.cc:9318-9320
// and 9364-9378), whatever the alignment. Head data, a head written between
// the chunks (-ERANGE) and a snapshot with its head written between them,
// each unversioned and pinned, for both opcodes.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1ToK2M2CopyFromErasureToErasureIntegration(t *testing.T) {
	runCopyErasureToErasure(t, erasurePairK3M1ToK2M2, "osd-erasure-copyfrom-k3m1-to-k2m2-results.json")
}

// The baseline cells on the six-OSD topology from an owned optimized isa
// k=4,m=2 source, which holds a shard on every OSD, onto an owned optimized
// isa k=3,m=1 destination on four of them. Every copy-get asserts the
// destination's rounded max of 36864 bytes, which spans more than two
// stripes of the source (16384 bytes).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2ToK3M1CopyFromErasureToErasureIntegration(t *testing.T) {
	runCopyErasureToErasure(t, erasurePairK4M2ToK3M1, "osd-erasure-copyfrom-k4m2-to-k3m1-results.json")
}
