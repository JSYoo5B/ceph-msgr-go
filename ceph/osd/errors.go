package osd

import "errors"

// ErrRequest refuses an object request the pinned encoders cannot write or
// the selected OSD profile does not admit: invalid operations, placement,
// redirect, chunk or resubmission fields, or request wire data that does not
// decode.
var ErrRequest = errors.New("ceph osd: invalid object request")

// ErrRequestVersion refuses an MOSDOp header version that no pinned Tentacle
// encoder writes for the session's negotiated features.
var ErrRequestVersion = errors.New("ceph osd: MOSDOp version not written to this session")

// ErrFeatures refuses an OSD message encoding that the session's negotiated
// features or the selected OSD profile do not select. A request refused
// before it is sent for this reason also wraps ceph.ErrFeatures.
var ErrFeatures = errors.New("ceph osd: unsupported negotiated encoding features")
