// Package clientconv carries to the daemon roles the conversions between the
// public types of a client package whose shape differs from the protocol
// data and the codec types of internal/proto or the data types of ceph/*.
// The client package owns those conversions and installs them from its
// package initialization; a daemon role imports the client package, so it
// reads them after that initialization. Each conversion keeps one
// implementation without becoming public API of the client package. Being
// internal, the package is unreachable from other modules.
package clientconv

import (
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// OSD holds the conversions of package client/osd for its operation type Op,
// reply type Reply and OSDMap batch type Batch.
type OSD[Op, Reply, Batch any] struct {
	// Operation copies the fields every request operation carries: opcode,
	// flags, extent, truncation, data, version and the xattr, OMAP and
	// class inputs.
	Operation func(Op) osdproto.Operation
	// RequestOperation also includes the opcode-specific inputs.
	RequestOperation func(Op) osdproto.Operation
	// Outputs fills typed results after the reply has passed validation.
	Outputs func(*Reply, osdproto.Reply)
	// Reply copies a decoded reply, with its raw front and data, into the
	// public reply.
	Reply func(osdproto.Reply) Reply
	// MapBatch copies a decoded MOSDMap with its header versions.
	MapBatch func(message.Message, cephmaps.OSDMessage) Batch
}

var osdConversions any

// SetOSD installs the OSD conversions. Package client/osd calls it from its
// initialization; it is not for concurrent use.
func SetOSD[Op, Reply, Batch any](c OSD[Op, Reply, Batch]) { osdConversions = c }

// OSDOf returns the installed OSD conversions. It panics when none are
// installed for these types.
func OSDOf[Op, Reply, Batch any]() OSD[Op, Reply, Batch] {
	c, ok := osdConversions.(OSD[Op, Reply, Batch])
	if !ok {
		panic("clientconv: no OSD conversions for these types")
	}
	return c
}

// MDS holds the conversions of package client/mds for its MDSMap update type
// Update.
type MDS[Update any] struct {
	// MapUpdate copies a decoded MMDSMap into the public update, with the
	// filesystem ID (-1 when the source names none) and the MON session
	// generation that delivered it.
	MapUpdate func(m mdsproto.MDSMapMessage, filesystemID int32, generation uint64) Update
}

var mdsConversions any

// SetMDS installs the MDS conversions. Package client/mds calls it from its
// initialization; it is not for concurrent use.
func SetMDS[Update any](c MDS[Update]) { mdsConversions = c }

// MDSOf returns the installed MDS conversions. It panics when none are
// installed for these types.
func MDSOf[Update any]() MDS[Update] {
	c, ok := mdsConversions.(MDS[Update])
	if !ok {
		panic("clientconv: no MDS conversions for these types")
	}
	return c
}
