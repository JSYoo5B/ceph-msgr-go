package integration_test

import (
	"regexp"
)

// Ceph's wire result codes are negated Linux errno values, whatever the
// client's host. Go's syscall constants are the host's: on Windows
// syscall.EINTR lies in its APPLICATION_ERROR range, not at 4. A test that
// compares a Ceph reply with an errno uses these fixed values.
const (
	cephEPERM            = 1
	cephE2BIG            = 7
	cephEACCES           = 13
	cephEEXIST           = 17
	cephEINVAL           = 22
	cephENODATA          = 61
	cephEOPNOTSUPP       = 95
	cephETIMEDOUT        = 110
	cephENOENT           = 2
	cephEINTR      int32 = 4
)

// hostErrnoAsWireResult matches a host syscall errno converted to an integer,
// the form a wire result comparison would take.
var hostErrnoAsWireResult = regexp.MustCompile(`\b(?:u?int(?:8|16|32|64)?)\(\s*syscall\.E[A-Z0-9]+\s*\)`)
