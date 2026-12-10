package cephmsgr

import (
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clientconv"
)

// osdConversions are package client/osd's conversions between its public
// types and the OSD codec types, which the daemon roles share with it.
var osdConversions = clientconv.OSDOf[osd.OSDOperation, osd.OSDReply, osd.OSDPGCursor, osd.OSDMapBatch]()
