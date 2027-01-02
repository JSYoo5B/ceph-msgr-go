package control

// Ceph wire results use Linux errno numbers on every client platform.
const (
	cephEPERM  = 1
	cephEACCES = 13
	cephEBUSY  = 16
)
