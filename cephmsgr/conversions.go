package cephmsgr

import (
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clientconv"
)

// osdConversions are package client/osd's conversions between its public
// types and the OSD codec types, which the daemon roles share with it.
var osdConversions = clientconv.OSDOf[osd.Operation, osd.Reply, osd.PGCursor, osd.MapBatch]()

// mdsConversions are package client/mds's conversions between its public
// types and the MDS codec types, which the MDS daemon role shares with it.
var mdsConversions = clientconv.MDSOf[mds.MDSMapUpdate]()
