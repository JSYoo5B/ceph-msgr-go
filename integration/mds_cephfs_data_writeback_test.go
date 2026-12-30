package integration_test

//ceph:job

import (
	"testing"
)

// TestCephMDSCephFSWritebackFenceIntegration runs the same owned data fixture
// with the interrupted-writeback, revoke, restart and eviction recipe instead
// of the cap-snap restart. The interrupted OSD write ends with
// OutcomeUnknownError and is never resent, and the consumer flushes no size
// beyond its gap-free committed end. The eviction blocklists the shared
// ip:0/nonce, so the next write on the existing OSD connection returns
// -EBLOCKLISTED (PrimaryLogPG::do_op). The OSD drop happens after Messenger
// receipt only: a write applied while its reply was lost and partial
// application are not reproduced.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_data=1 capabilities=mds-writeback-fence
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_data=1 capabilities=mds-writeback-fence
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSWritebackFenceIntegration(t *testing.T) {
	runCephMDSCephFSDataAcceptance(t, cephfsDataWritebackFenceRestart)
}

// TestCephMDSCephFSMixedWritebackRecoveryIntegration runs the same owned data
// fixture with the mixed-extent writeback recipe: a confirmed prefix, an
// unknown gap and a confirmed extent beyond it, a metadata flush of the prefix
// only and an owned MDS restart. Native statx and a native read must then show
// the prefix alone while the native object view holds both completed writes,
// and no write is resent. A withheld reply after apply, a loss before receipt
// and partial application are not reproduced.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_data=1 capabilities=mds-writeback-fence,mds-writeback-mixed
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_data=1 capabilities=mds-writeback-fence,mds-writeback-mixed
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSMixedWritebackRecoveryIntegration(t *testing.T) {
	runCephMDSCephFSDataAcceptance(t, cephfsDataMixedWritebackRestart)
}
