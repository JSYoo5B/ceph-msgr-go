package maps

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// MgrCommand is one MonCommand descriptor a MGR daemon advertises in its
// beacon (ceph/ceph/blob/v20.2.4/src/mon/MonCommand.h). The strings are raw
// descriptors; this package neither parses nor executes them.
type MgrCommand struct {
	Command, Help, Module, Permissions string
	Flags                              uint64
}

// MgrClient is one RADOS client a MGR daemon reports for blocklisting: a
// name and its address vector, which may be empty.
type MgrClient struct {
	Name      string
	Addresses []ceph.Address
}

// MgrBeacon is the caller-supplied content of one MMgrBeacon. Every field is
// the consumer's: availability, advertised (not bound) addresses, modules,
// command descriptors, metadata, services, features and clients.
type MgrBeacon struct {
	GlobalID        uint64
	ServerAddresses []ceph.Address
	Available       bool
	Name            string // The bare MGR ID, without "mgr.".
	FSID            ceph.FSID
	Commands        []MgrCommand
	Metadata        map[string]string
	Services        map[string]string
	Modules         []ModuleInfo
	Features        uint64
	Clients         []MgrClient
}
