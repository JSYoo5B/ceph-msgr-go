package message

import "errors"

// ErrFrame reports a malformed frame or message encoding: a field that does
// not decode, a length beyond its limit, or trailing bytes.
var ErrFrame = errors.New("ceph messenger: malformed frame")
