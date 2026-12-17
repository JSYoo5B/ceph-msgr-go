package osd

import "errors"

// ErrRequest refuses an object request the pinned encoders cannot write or
// the selected OSD profile does not admit: invalid operations, placement,
// redirect, chunk or resubmission fields, or request wire data that does not
// decode. An input variant set on an opcode that does not own it also returns ErrRequest.
var ErrRequest = errors.New("ceph osd: invalid object request")

// ErrRequestVersion refuses an MOSDOp header version that no pinned Tentacle
// encoder writes for the session's negotiated features.
var ErrRequestVersion = errors.New("ceph osd: MOSDOp version not written to this session")

// ErrFeatures refuses an OSD message encoding that the session's negotiated
// features or the selected OSD profile do not select. Some client/osd and
// daemon/mds request paths that refuse a request for this reason also wrap
// ceph.ErrFeatures; the backoff admission check wraps message.ErrFrame
// instead.
var ErrFeatures = errors.New("ceph osd: unsupported negotiated encoding features")
