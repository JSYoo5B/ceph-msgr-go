package mgr

// Ceph wire results use Linux errno numbers on every client platform.
const (
	cephEACCES  = 13
	cephEINVAL  = 22
	cephENODATA = 61
)
