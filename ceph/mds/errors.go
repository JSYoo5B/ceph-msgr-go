package mds

import "errors"

// ErrMap refuses MDS map or MDS daemon control wire data that does not
// decode, or that exceeds the map bounds.
var ErrMap = errors.New("ceph mds: invalid current map wire data")

// ErrOptionalMetadata refuses InodeStat optional metadata that does not
// decode or exceeds its option bound.
var ErrOptionalMetadata = errors.New("ceph mds: invalid InodeStat optional metadata")

// ErrRequest refuses CephFS client request or reply wire data that the pinned
// encoders cannot write or that does not decode.
var ErrRequest = errors.New("ceph mds: invalid client request or reply wire data")

// ErrSession refuses CephFS client session wire data that the pinned encoders
// cannot write or that does not decode.
var ErrSession = errors.New("ceph mds: invalid client session wire data")
