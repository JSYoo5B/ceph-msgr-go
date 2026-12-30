package integration_test

//ceph:job

import (
	"testing"
)

// TestCephMDSCephFSWritebackOutcomesIntegration runs the same owned data
// fixture with two writers on one new file and no MDS restart. Writer 1
// completes A; writer 2, a second client instance of the owned identity
// holding Fw beside writer 1, writes B, which the OSD applies while its reply
// is withheld on the client side, so writer 2 records an unknown outcome and
// the native object view shows B. Writer 1's one consumer write of C and D
// completes C, and D's request frame is dropped on the client side before
// the OSD receives it. A WRITE followed by a failing ASSERT_VERSION in one
// request is refused whole. Writer 1 flushes A's end only (each writer
// reports its own gap-free prefix); native statx and a native read show A
// alone and the native object view, with object versions, shows A and C on
// object 0 and B alone on object 1. Writer 1 is then evicted: its next object
// write is fenced with -EBLOCKLISTED and the objects and versions stay
// unchanged with C in place. The test consumer invokes every object write
// once and its ledger refuses a retry of every completed or unknown one. What
// the client sent below that invocation is not counted: the object versions,
// read after each unknown call, rule out a later application of that write,
// not a duplicate of the same request identity that the OSD suppressed.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_data=1 capabilities=mds-writeback-fence,mds-writeback-mixed
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_data=1 capabilities=mds-writeback-fence,mds-writeback-mixed
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSWritebackOutcomesIntegration(t *testing.T) {
	runCephMDSCephFSDataAcceptance(t, cephfsDataWritebackOutcomes)
}

// TestCephMDSCephFSUncertainPrefixFlushIntegration runs the same owned data
// fixture with the mixed ledger of the mixed-extent recipe (A completed, B
// dropped by the OSD after receipt, C completed) and makes the metadata flush
// of A's end itself uncertain: the owned MDS drops the admitted UPDATE, a
// completed D beyond the gap prepares a second UPDATE of the same size, and
// the owned rank-0 MDS restarts. After reconnect both UPDATEs are recovered
// explicitly and applied as new flushes of A's end. Native statx and a native
// read show A alone; the native object view shows A and C on object 0 and D
// after a hole on object 1, at the versions of their completed writes. The
// owned OSD is then stopped and started, and the objects, versions, file
// metadata and Go reads by the new OSD map are unchanged. The BlueStore OSD
// exits without unmounting (osd_fast_shutdown=true); the fixture's MemStore
// OSD runs with osd_fast_shutdown=false, so its orderly shutdown saves the
// objects (MemStore::umount) and the MemStore row is no crash test.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_data=1 capabilities=mds-writeback-fence,mds-writeback-mixed,mds-writeback-persist
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_data=1 capabilities=mds-writeback-fence,mds-writeback-mixed,mds-writeback-persist
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSUncertainPrefixFlushIntegration(t *testing.T) {
	runCephMDSCephFSDataAcceptance(t, cephfsDataUncertainPrefixRestart)
}
