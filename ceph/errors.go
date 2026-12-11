package ceph

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ErrFeatures means a peer requires Messenger features this side does not
// support, or a selected option or operation needs a Messenger feature or
// encoding the library does not implement or the peer did not negotiate.
var ErrFeatures = errors.New("ceph messenger: unsupported required features")

// ErrMonAuthBusy, returned by a MON role's KeyServer.StartSession
// (daemon/mon), refuses a client with -EBUSY: the auth service is not ready
// or no global ID is available.
var ErrMonAuthBusy = errors.New("cephx: MON auth service not ready or no global ID available")

// ErrMonMessageVersion refuses a MON-role message header other than the one
// a pinned encoder writes for the session (an older version inside the
// compat range included). It wraps wire.ErrVersion.
var ErrMonMessageVersion = fmt.Errorf("%w: MON-role message header not admitted", wire.ErrVersion)

// ErrMonMessageContent refuses MON-role message content a pinned encoder
// could not have produced: keys out of order or repeated, a malformed raw
// structure, inconsistent nested lengths, or a field out of its wire range.
var ErrMonMessageContent = errors.New("ceph messenger: invalid MON-role message content")

// ErrMonMessageFeature refuses a MON-role message encoding the session's
// negotiated features do not select (the pinned encoder would write another
// form).
var ErrMonMessageFeature = errors.New("ceph messenger: session features do not select this MON-role message encoding")
