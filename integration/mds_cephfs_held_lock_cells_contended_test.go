package integration_test

//ceph:job

import (
	"testing"
)

// TestCephMDSCephFSWaitingFlockRecoveryIntegration holds one exclusive FLOCK
// lock and submits a blocking exclusive acquire of a second owner behind it
// before the owned MDS restart. The native op tracker of each incarnation must
// show that request in flight and "failed to add lock, waiting", and its local
// wait must expire without a reply. The reconnect blob carries only the held
// lock; the waiting request is resubmitted once with its original TID. After
// adoption the native probe is still refused and GETFILELOCK names the first
// owner; once that owner unlocks, the resubmitted request is granted (result
// 0), GETFILELOCK names the second owner and the native probe stays refused
// until it unlocks too. Not covered: a waiter of another client and FCNTL
// waiters.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs=1 capabilities=mds-held-flock-wait
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs=1 capabilities=mds-held-flock-wait
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSWaitingFlockRecoveryIntegration(t *testing.T) {
	runCephFSRecovery(t, waitingHeldFlock)
}

// TestCephMDSCephFSInterruptedFlockRecoveryIntegration is the waiting cell
// with the resubmitted waiting request interrupted on the new incarnation: the
// interrupt answers 0, the waiting request -EINTR, the native op tracker no
// longer holds it, and after the first owner's unlock the native probe
// acquires, so the interrupted waiter was never granted. Not covered: the
// interrupt-versus-grant race and an interrupt sent before the restart.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs=1 capabilities=mds-held-flock-wait
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs=1 capabilities=mds-held-flock-wait
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSInterruptedFlockRecoveryIntegration(t *testing.T) {
	runCephFSRecovery(t, interruptedHeldFlock)
}

// TestCephMDSCephFSTwoClientFlockRecoveryIntegration holds shared FLOCK locks
// of two owners on two Go client sessions (two GlobalIDs of the recovery
// identity) on one inode across the owned MDS restart. Both sessions become
// Lost; each reconnects to the new incarnation with its own capability and
// its own one-record blob, the restart client first, so the MDS restores the
// locks in that order. GETFILELOCK from the restart client names its own lock
// first and, after its unlock, the second client's lock, with that client's
// GlobalID; the native exclusive probe stays refused until both unlock. Not
// covered: more than two clients and a client that does not reconnect.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs=1 capabilities=exclusive-mds-cephfs
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs=1 capabilities=exclusive-mds-cephfs
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSTwoClientFlockRecoveryIntegration(t *testing.T) {
	runCephFSRecovery(t, twoClientHeldFlock)
}
