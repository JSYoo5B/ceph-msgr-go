package osd

import (
	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clientconv"
)

// osdConversions are package client/osd's conversions between its public
// types and the OSD codec types, which the OSD role shares with it.
var osdConversions = clientconv.OSDOf[osdclient.Operation, osdclient.Reply, osdclient.MapBatch]()
