package mds

import (
	mdsclient "github.com/JSYoo5B/ceph-msgr-go/client/mds"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clientconv"
)

// mdsConversions are package client/mds's conversions between its public
// types and the MDS codec types, which the MDS role shares with it.
var mdsConversions = clientconv.MDSOf[mdsclient.MapUpdate]()
