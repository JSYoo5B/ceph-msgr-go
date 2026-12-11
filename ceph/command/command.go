package command

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// MgrCommandRequest is a received MMgrCommand or MCommand: the FSID field
// (zero from a client's MMgrCommand, the cluster FSID in a tell MCommand)
// and the command strings. The bulk input is the message's data segment.
type MgrCommandRequest struct {
	FSID    ceph.FSID
	Command []string
}
